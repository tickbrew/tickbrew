//! Integration tests for `tickbrew_client_core::control`.

use std::{collections::BTreeMap, ffi::OsStr, path::PathBuf};

use tickbrew_client_core::{
    ArrangementNode, LinkGroup, View, ViewLive, Workspace, WorkspaceOp,
    control::{
        AgentGrant, AgentName, ApplyCheckError, ApplyForbidden, ControlModule, ControlOperation,
        ControlPathError, ControlRight, ControlRights, RecordEntry, RecordEvent, RecordOperation,
        RecordPath, RecordResult, RequiredRight, check_apply_rights, check_operation, check_rights,
        default_record_path, default_settings_path, required_rights, required_rights_for_apply,
    },
};

#[cfg(unix)]
use tickbrew_client_core::control::{
    CONTROL_SETTINGS_SCHEMA, ControlRecord, ControlSettingsFile, RecordError, SettingsError,
    SettingsLoad, SettingsStamp, secret_random,
};

fn req(module: ControlModule, right: ControlRight) -> RequiredRight {
    RequiredRight::new(module, right)
}

fn sorted(mut v: Vec<RequiredRight>) -> Vec<RequiredRight> {
    v.sort();
    v.dedup();
    v
}

// ============================================================================
// 1. Rights and modules (platform-independent)
// ============================================================================

#[test]
fn modules_and_view_kinds_match_contract() {
    assert_eq!(ControlModule::ALL.len(), 9);
    let expected = [
        ("workspace", ControlModule::Workspace),
        ("chart", ControlModule::Chart),
        ("watchlist", ControlModule::Watchlist),
        ("positions", ControlModule::Positions),
        ("orders", ControlModule::Orders),
        ("account", ControlModule::Account),
        ("clx", ControlModule::Clx),
        ("session", ControlModule::Session),
        ("screen", ControlModule::Screen),
    ];
    for (name, module) in expected {
        assert_eq!(module.as_str(), name);
        assert_eq!(ControlModule::from_name(name), Some(module));
        assert_eq!(name.parse::<ControlModule>().ok(), Some(module));
    }
    assert_eq!(ControlModule::from_name("unknown"), None);
    assert_eq!(ControlModule::from_name("CHART"), None);

    // View kinds map only to the 5 workspace view modules.
    for (kind, module) in [
        ("chart", ControlModule::Chart),
        ("watchlist", ControlModule::Watchlist),
        ("positions", ControlModule::Positions),
        ("orders", ControlModule::Orders),
        ("account", ControlModule::Account),
    ] {
        assert_eq!(ControlModule::from_view_kind(kind), Some(module));
    }
    for non_view in [
        "workspace",
        "clx",
        "session",
        "screen",
        "dom",
        "unknown",
        "",
    ] {
        assert_eq!(
            ControlModule::from_view_kind(non_view),
            None,
            "{non_view:?} must not map to a view module"
        );
    }
}

#[test]
fn control_rights_bits_and_text_form_are_strict() {
    let valid = [
        ("---", false, false, false),
        ("r--", true, false, false),
        ("-w-", false, true, false),
        ("rw-", true, true, false),
        ("--x", false, false, true),
        ("r-x", true, false, true),
        ("-wx", false, true, true),
        ("rwx", true, true, true),
    ];
    for (text, r, w, x) in valid {
        let parsed: ControlRights = text.parse().expect("valid rights");
        assert_eq!(parsed.as_str(), text);
        assert_eq!(parsed.to_string(), text);
        assert_eq!(parsed.has(ControlRight::Read), r);
        assert_eq!(parsed.has(ControlRight::Write), w);
        assert_eq!(parsed.has(ControlRight::Execute), x);
        // No right implies another.
        assert_eq!(parsed, ControlRights::new(r, w, x));
    }

    for invalid in [
        "", "r", "rw", "rwx-", "rwx ", " rwx", "R--", "-W-", "--X", "xwr", "wrx", "r-w", "w--",
        "-r-", "--r", "+r", "777", "rrr", "r-?",
    ] {
        assert!(
            invalid.parse::<ControlRights>().is_err(),
            "expected {invalid:?} to be rejected"
        );
    }
}

// ============================================================================
// 2. Required rights table and `apply` evaluation (platform-independent)
// ============================================================================

#[test]
fn every_operation_in_contract_table_has_exact_required_rights() {
    use ControlModule as M;
    use ControlOperation as Op;
    use ControlRight as R;

    let all_reads: Vec<RequiredRight> = M::ALL.into_iter().map(|m| req(m, R::Read)).collect();

    let rows: Vec<(ControlOperation, Vec<RequiredRight>)> = vec![
        // Reads
        (Op::ReadRoot, vec![]),
        (Op::ReadSession, vec![req(M::Session, R::Read)]),
        (Op::ReadClx, vec![req(M::Clx, R::Read)]),
        (Op::ReadWorkspace, vec![req(M::Workspace, R::Read)]),
        (Op::ReadWorkspaceView, vec![req(M::Workspace, R::Read)]),
        (Op::ReadWindow, vec![req(M::Workspace, R::Read)]),
        (Op::ReadView(M::Chart), vec![req(M::Chart, R::Read)]),
        (Op::ReadView(M::Watchlist), vec![req(M::Watchlist, R::Read)]),
        (Op::ReadView(M::Positions), vec![req(M::Positions, R::Read)]),
        (Op::ReadView(M::Orders), vec![req(M::Orders, R::Read)]),
        (Op::ReadView(M::Account), vec![req(M::Account, R::Read)]),
        (Op::ReadScreenTree, all_reads.clone()),
        (Op::ReadScreenFrame, all_reads),
        // Window & workspace execs
        (Op::FocusView, vec![req(M::Workspace, R::Write)]),
        (Op::SelectLinkGroup, vec![req(M::Workspace, R::Write)]),
        (Op::SetTheme, vec![req(M::Workspace, R::Write)]),
        (Op::DismissRestartNotice, vec![req(M::Workspace, R::Write)]),
        (Op::CloseSymbolSearch, vec![req(M::Workspace, R::Write)]),
        (
            Op::SetInterval,
            vec![req(M::Chart, R::Write), req(M::Workspace, R::Write)],
        ),
        (Op::SetOrderFilter, vec![req(M::Orders, R::Write)]),
        (Op::SetShowClosed, vec![req(M::Positions, R::Write)]),
        // View execs
        (Op::SetRange, vec![req(M::Chart, R::Write)]),
        (Op::FollowLatest, vec![req(M::Chart, R::Write)]),
        // Session execs
        (
            Op::SelectAccount,
            vec![req(M::Session, R::Write), req(M::Workspace, R::Write)],
        ),
        (Op::CloseConnectForm, vec![req(M::Session, R::Write)]),
        (Op::Retry, vec![req(M::Session, R::Execute)]),
        // CLX execs
        (Op::ClxOpen, vec![req(M::Clx, R::Write)]),
        (Op::ClxCancel, vec![req(M::Clx, R::Write)]),
        (Op::ClxDismiss, vec![req(M::Clx, R::Write)]),
        (Op::ClxConfirm, vec![req(M::Clx, R::Execute)]),
    ];

    for (op, expected) in rows {
        let actual = required_rights(op);
        assert_eq!(
            sorted(actual.clone()),
            sorted(expected.clone()),
            "op {op:?}"
        );

        // Grant with exact rights passes.
        let mut exact = AgentGrant::empty();
        for r in &expected {
            exact = exact.with_right(r.module, r.right);
        }
        assert_eq!(check_rights(&exact, &actual), Ok(()));
        assert_eq!(check_operation(&exact, op), Ok(actual.clone()));

        // Removing any single required right causes refusal.
        for missing in &expected {
            let mut partial = AgentGrant::empty();
            for r in &expected {
                if r != missing {
                    partial = partial.with_right(r.module, r.right);
                }
            }
            assert_eq!(
                check_rights(&partial, &actual),
                Err(vec![*missing]),
                "op {op:?} should fail without {missing:?}"
            );
            assert_eq!(check_operation(&partial, op), Err(vec![*missing]));
        }

        // Empty grant passes only for ReadRoot.
        if expected.is_empty() {
            assert_eq!(check_operation(&AgentGrant::empty(), op), Ok(vec![]));
        } else {
            assert!(check_operation(&AgentGrant::empty(), op).is_err());
        }
    }
}

fn plain_view(id: &str, kind: &str, group: Option<&str>) -> View {
    View {
        id: id.to_owned(),
        kind: kind.to_owned(),
        link_group: group.map(str::to_owned),
        settings: None,
        extra: BTreeMap::new(),
    }
}

#[test]
fn apply_remove_and_add_without_right_on_kind_is_refused() {
    let ws = Workspace::first("alice", "main");
    let chart_id = ws
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap()
        .id
        .clone();

    // Agent has workspace: w and watchlist: w, but NOT chart: w (nor workspace: r).
    let grant = AgentGrant::empty()
        .with_right(ControlModule::Workspace, ControlRight::Write)
        .with_right(ControlModule::Watchlist, ControlRight::Write);
    let grant_with_read = grant
        .clone()
        .with_right(ControlModule::Workspace, ControlRight::Read);

    let ops = vec![
        WorkspaceOp::RemoveView { id: chart_id },
        WorkspaceOp::AddView {
            view: plain_view("new-wl", "watchlist", None),
            window: "w-main".to_owned(),
            path: vec![0],
        },
    ];

    assert_eq!(
        check_apply_rights(&grant, &ws, &ops),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::Opaque))
    );
    assert_eq!(
        check_apply_rights(&grant_with_read, &ws, &ops),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::MissingRights(
            vec![req(ControlModule::Chart, ControlRight::Write)]
        )))
    );

    // Also removing watchlist (allowed) and adding chart (disallowed) fails atomically.
    let wl_id = ws
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .unwrap()
        .id
        .clone();
    let ops2 = vec![
        WorkspaceOp::RemoveView { id: wl_id },
        WorkspaceOp::AddView {
            view: plain_view("new-chart", "chart", None),
            window: "w-main".to_owned(),
            path: vec![0],
        },
    ];
    assert_eq!(
        check_apply_rights(&grant, &ws, &ops2),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::MissingRights(
            vec![req(ControlModule::Chart, ControlRight::Write)]
        )))
    );
}

#[test]
fn apply_bind_group_checks_every_view_kind_and_group_filled_earlier_in_batch() {
    let ws = Workspace::first("alice", "main");
    let inst = "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/EURUSD".to_owned();

    // Group "A" has chart and watchlist. Agent without chart: w cannot bind group "A".
    let no_chart = AgentGrant::empty()
        .with_right(ControlModule::Workspace, ControlRight::Write)
        .with_right(ControlModule::Watchlist, ControlRight::Write);
    let no_chart_with_read = no_chart
        .clone()
        .with_right(ControlModule::Workspace, ControlRight::Read);
    let bind_a = vec![WorkspaceOp::Bind {
        group: Some("A".to_owned()),
        view: None,
        instrument: Some(inst.clone()),
    }];
    assert_eq!(
        check_apply_rights(&no_chart, &ws, &bind_a),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::Opaque))
    );
    assert_eq!(
        check_apply_rights(&no_chart_with_read, &ws, &bind_a),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::MissingRights(
            vec![req(ControlModule::Chart, ControlRight::Write)]
        )))
    );

    // Deleting group "A" with color: null also requires chart: w and watchlist: w.
    let delete_a = vec![WorkspaceOp::SetLinkGroup {
        id: "A".to_owned(),
        color: None,
    }];
    assert_eq!(
        check_apply_rights(&no_chart, &ws, &delete_a),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::Opaque))
    );
    assert_eq!(
        check_apply_rights(&no_chart_with_read, &ws, &delete_a),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::MissingRights(
            vec![req(ControlModule::Chart, ControlRight::Write)]
        )))
    );

    // Group "B" created and filled earlier in the same batch: required rights reflect the added view.
    let ops = vec![
        WorkspaceOp::SetLinkGroup {
            id: "B".to_owned(),
            color: Some("#ff0000".to_owned()),
        },
        WorkspaceOp::AddView {
            view: plain_view("v-pos-b", "positions", Some("B")),
            window: "w-main".to_owned(),
            path: vec![1],
        },
        WorkspaceOp::Bind {
            group: Some("B".to_owned()),
            view: None,
            instrument: Some(inst.clone()),
        },
    ];
    assert_eq!(
        required_rights_for_apply(&ws, &ops),
        Ok(sorted(vec![
            req(ControlModule::Workspace, ControlRight::Write),
            req(ControlModule::Positions, ControlRight::Write),
        ]))
    );

    // Moving an existing view into a new group via set_view, then deleting the group with null.
    let orders_id = ws
        .layout
        .views
        .iter()
        .find(|v| v.kind == "orders")
        .unwrap()
        .id
        .clone();
    let ops_link_then_delete = vec![
        WorkspaceOp::SetLinkGroup {
            id: "C".to_owned(),
            color: Some("#00ff00".to_owned()),
        },
        WorkspaceOp::SetView {
            id: orders_id,
            settings: None,
            link_group: Some(Some("C".to_owned())),
        },
        WorkspaceOp::SetLinkGroup {
            id: "C".to_owned(),
            color: None,
        },
    ];
    assert_eq!(
        required_rights_for_apply(&ws, &ops_link_then_delete),
        Ok(sorted(vec![
            req(ControlModule::Workspace, ControlRight::Write),
            req(ControlModule::Orders, ControlRight::Write),
        ]))
    );

    // Binding a single unlinked view needs only workspace + that view's kind.
    let pos_id = ws
        .layout
        .views
        .iter()
        .find(|v| v.kind == "positions")
        .unwrap()
        .id
        .clone();
    let ws_and_pos = AgentGrant::empty()
        .with_right(ControlModule::Workspace, ControlRight::Write)
        .with_right(ControlModule::Positions, ControlRight::Write);
    assert_eq!(
        check_apply_rights(
            &ws_and_pos,
            &ws,
            &[WorkspaceOp::Bind {
                group: None,
                view: Some(pos_id),
                instrument: Some(inst),
            }]
        ),
        Ok(sorted(vec![
            req(ControlModule::Workspace, ControlRight::Write),
            req(ControlModule::Positions, ControlRight::Write),
        ]))
    );

    // Arrange and recoloring a link group need only workspace: w.
    let ws_only = AgentGrant::empty().with_right(ControlModule::Workspace, ControlRight::Write);
    assert_eq!(
        check_apply_rights(
            &ws_only,
            &ws,
            &[
                WorkspaceOp::Arrange {
                    window: "w-main".to_owned(),
                    arrangement: ws.layout.windows[0].arrangement.clone(),
                },
                WorkspaceOp::SetLinkGroup {
                    id: "A".to_owned(),
                    color: Some("#0000ff".to_owned()),
                },
            ]
        ),
        Ok(vec![req(ControlModule::Workspace, ControlRight::Write)])
    );
}

#[test]
fn apply_distinguishes_forbidden_unsupported_and_invalid() {
    let mut ws = Workspace::first("alice", "main");
    let full = ControlModule::ALL
        .into_iter()
        .fold(AgentGrant::empty(), |g, m| {
            g.with_rights(m, ControlRights::ALL)
        });

    // Without workspace: w, apply is immediately forbidden before checking ops.
    assert_eq!(
        check_apply_rights(
            &AgentGrant::empty(),
            &ws,
            &[WorkspaceOp::SetWindow {
                window: "w-2".to_owned(),
                arrangement: Some(ArrangementNode::empty_tabs()),
            }]
        ),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::MissingRights(
            vec![req(ControlModule::Workspace, ControlRight::Write)]
        )))
    );

    // set_privacy is always forbidden even with full rights.
    assert_eq!(
        check_apply_rights(
            &full,
            &ws,
            &[WorkspaceOp::SetPrivacy {
                masked: vec!["balance".to_owned()]
            }]
        ),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::SetPrivacy))
    );

    // set_window is unsupported.
    assert!(matches!(
        check_apply_rights(
            &full,
            &ws,
            &[WorkspaceOp::SetWindow {
                window: "w-2".to_owned(),
                arrangement: Some(ArrangementNode::empty_tabs()),
            }]
        ),
        Err(ApplyCheckError::Unsupported(_))
    ));

    // Empty batch is invalid.
    assert!(matches!(
        check_apply_rights(&full, &ws, &[]),
        Err(ApplyCheckError::Invalid(_))
    ));

    // Unknown view kind is forbidden.
    assert_eq!(
        check_apply_rights(
            &full,
            &ws,
            &[WorkspaceOp::AddView {
                view: plain_view("v-dom", "dom", None),
                window: "w-main".to_owned(),
                path: vec![1],
            }]
        ),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::UnknownViewKind(
            "dom".to_owned()
        )))
    );

    // set_view changing link_group only needs workspace + that view's kind (not other views in the group).
    let account_id = ws
        .layout
        .views
        .iter()
        .find(|v| v.kind == "account")
        .unwrap()
        .id
        .clone();
    let only_ws_and_account = AgentGrant::empty()
        .with_right(ControlModule::Workspace, ControlRight::Write)
        .with_right(ControlModule::Account, ControlRight::Write);
    assert_eq!(
        check_apply_rights(
            &only_ws_and_account,
            &ws,
            &[WorkspaceOp::SetView {
                id: account_id,
                settings: None,
                link_group: Some(Some("A".to_owned())),
            }]
        ),
        Ok(sorted(vec![
            req(ControlModule::Workspace, ControlRight::Write),
            req(ControlModule::Account, ControlRight::Write),
        ]))
    );

    // Workspace with an unknown view already in a link group: binding that group is forbidden.
    ws.layout.link_groups.push(LinkGroup {
        id: "U".to_owned(),
        color: "#111111".to_owned(),
        extra: BTreeMap::new(),
    });
    ws.apply(&[WorkspaceOp::AddView {
        view: plain_view("v-future", "dom", Some("U")),
        window: "w-main".to_owned(),
        path: vec![1],
    }])
    .unwrap();
    assert_eq!(
        check_apply_rights(
            &full,
            &ws,
            &[WorkspaceOp::Bind {
                group: Some("U".to_owned()),
                view: None,
                instrument: None,
            }]
        ),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::UnknownViewKind(
            "dom".to_owned()
        )))
    );

    // Nonexistent view with valid rights returns Invalid (Conflict from Workspace::apply).
    assert!(matches!(
        check_apply_rights(
            &full,
            &ws,
            &[WorkspaceOp::SetLive {
                id: "missing-view".to_owned(),
                live: ViewLive::default(),
            }]
        ),
        Err(ApplyCheckError::Invalid(_))
    ));
}

#[test]
fn apply_set_live_on_existing_view_with_only_workspace_write_is_refused() {
    let ws = Workspace::first("alice", "main");
    let chart_id = ws
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap()
        .id
        .clone();

    let ws_w_only = AgentGrant::empty().with_right(ControlModule::Workspace, ControlRight::Write);
    assert!(matches!(
        check_apply_rights(
            &ws_w_only,
            &ws,
            &[WorkspaceOp::SetLive {
                id: chart_id.clone(),
                live: ViewLive::default(),
            }]
        ),
        Err(ApplyCheckError::Forbidden(_))
    ));

    let ws_rw_only = AgentGrant::empty()
        .with_right(ControlModule::Workspace, ControlRight::Read)
        .with_right(ControlModule::Workspace, ControlRight::Write);
    assert_eq!(
        check_apply_rights(
            &ws_rw_only,
            &ws,
            &[WorkspaceOp::SetLive {
                id: chart_id.clone(),
                live: ViewLive::default(),
            }]
        ),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::MissingRights(
            vec![req(ControlModule::Chart, ControlRight::Write)]
        )))
    );

    let ws_and_chart = AgentGrant::empty()
        .with_right(ControlModule::Workspace, ControlRight::Write)
        .with_right(ControlModule::Chart, ControlRight::Write);
    assert_eq!(
        check_apply_rights(
            &ws_and_chart,
            &ws,
            &[WorkspaceOp::SetLive {
                id: chart_id,
                live: ViewLive::default(),
            }]
        ),
        Ok(sorted(vec![
            req(ControlModule::Workspace, ControlRight::Write),
            req(ControlModule::Chart, ControlRight::Write),
        ]))
    );
}

#[test]
fn apply_without_workspace_read_hides_workspace_contents_and_with_read_keeps_details() {
    let mut ws = Workspace::first("alice", "main");
    ws.layout.link_groups.push(LinkGroup {
        id: "U".to_owned(),
        color: "#111111".to_owned(),
        extra: BTreeMap::new(),
    });
    ws.apply(&[WorkspaceOp::AddView {
        view: plain_view("v-future", "dom", Some("U")),
        window: "w-main".to_owned(),
        path: vec![1],
    }])
    .unwrap();

    let chart_id = ws
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap()
        .id
        .clone();

    // Agent with workspace: w only (NO workspace: r, NO chart: w).
    let no_read = AgentGrant::empty()
        .with_right(ControlModule::Workspace, ControlRight::Write)
        .with_right(ControlModule::Watchlist, ControlRight::Write);

    let missing_remove = check_apply_rights(
        &no_read,
        &ws,
        &[WorkspaceOp::RemoveView {
            id: "missing-view".to_owned(),
        }],
    )
    .unwrap_err();
    let unpermitted_remove = check_apply_rights(
        &no_read,
        &ws,
        &[WorkspaceOp::RemoveView {
            id: chart_id.clone(),
        }],
    )
    .unwrap_err();
    let unknown_kind_remove = check_apply_rights(
        &no_read,
        &ws,
        &[WorkspaceOp::RemoveView {
            id: "v-future".to_owned(),
        }],
    )
    .unwrap_err();
    let missing_set_live = check_apply_rights(
        &no_read,
        &ws,
        &[WorkspaceOp::SetLive {
            id: "missing-view".to_owned(),
            live: ViewLive::default(),
        }],
    )
    .unwrap_err();
    let unpermitted_set_live = check_apply_rights(
        &no_read,
        &ws,
        &[WorkspaceOp::SetLive {
            id: chart_id.clone(),
            live: ViewLive::default(),
        }],
    )
    .unwrap_err();
    let unknown_kind_set_live = check_apply_rights(
        &no_read,
        &ws,
        &[WorkspaceOp::SetLive {
            id: "v-future".to_owned(),
            live: ViewLive::default(),
        }],
    )
    .unwrap_err();
    let missing_group_bind = check_apply_rights(
        &no_read,
        &ws,
        &[WorkspaceOp::Bind {
            group: Some("NO-SUCH-GROUP".to_owned()),
            view: None,
            instrument: None,
        }],
    )
    .unwrap_err();
    let unpermitted_group_bind = check_apply_rights(
        &no_read,
        &ws,
        &[WorkspaceOp::Bind {
            group: Some("A".to_owned()),
            view: None,
            instrument: None,
        }],
    )
    .unwrap_err();
    let unknown_group_bind = check_apply_rights(
        &no_read,
        &ws,
        &[WorkspaceOp::Bind {
            group: Some("U".to_owned()),
            view: None,
            instrument: None,
        }],
    )
    .unwrap_err();
    let dup_add_view = check_apply_rights(
        &no_read,
        &ws,
        &[WorkspaceOp::AddView {
            view: plain_view(&chart_id, "watchlist", None),
            window: "w-main".to_owned(),
            path: vec![0],
        }],
    )
    .unwrap_err();
    let missing_window_arrange = check_apply_rights(
        &no_read,
        &ws,
        &[WorkspaceOp::Arrange {
            window: "no-such-window".to_owned(),
            arrangement: ArrangementNode::empty_tabs(),
        }],
    )
    .unwrap_err();

    let all_no_read = [
        &missing_remove,
        &unpermitted_remove,
        &unknown_kind_remove,
        &missing_set_live,
        &unpermitted_set_live,
        &unknown_kind_set_live,
        &missing_group_bind,
        &unpermitted_group_bind,
        &unknown_group_bind,
        &dup_add_view,
        &missing_window_arrange,
    ];
    for err in all_no_read {
        assert_eq!(
            err, &missing_remove,
            "all workspace-content-dependent refusals without workspace:r must match"
        );
        assert!(matches!(err, ApplyCheckError::Forbidden(_)));
    }
    let text = missing_remove.to_string();
    for forbidden_substr in [
        "missing-view",
        chart_id.as_str(),
        "v-future",
        "dom",
        "chart",
        "watchlist",
        "workspace",
        "NO-SUCH-GROUP",
        "no-such-window",
    ] {
        assert!(
            !text.contains(forbidden_substr),
            "opaque refusal {text:?} must not mention {forbidden_substr:?}"
        );
    }

    // With workspace:r, the distinct detailed answers stay.
    let with_read = no_read.with_right(ControlModule::Workspace, ControlRight::Read);
    assert!(matches!(
        check_apply_rights(
            &with_read,
            &ws,
            &[WorkspaceOp::RemoveView {
                id: "missing-view".to_owned(),
            }]
        ),
        Err(ApplyCheckError::Invalid(_))
    ));
    assert_eq!(
        check_apply_rights(
            &with_read,
            &ws,
            &[WorkspaceOp::RemoveView {
                id: chart_id.clone(),
            }]
        ),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::MissingRights(
            vec![req(ControlModule::Chart, ControlRight::Write)]
        )))
    );
    assert_eq!(
        check_apply_rights(
            &with_read,
            &ws,
            &[WorkspaceOp::RemoveView {
                id: "v-future".to_owned(),
            }]
        ),
        Err(ApplyCheckError::Forbidden(ApplyForbidden::UnknownViewKind(
            "dom".to_owned()
        )))
    );
}

// ============================================================================
// 3. AgentName & Default paths (platform-independent)
// ============================================================================

#[test]
fn agent_name_rules_are_enforced() {
    for valid in [
        "a",
        "helper",
        "agent-01",
        "user1",
        "my-user",
        "a0123456789-bcdefghijklmnopqrstu", // 32 chars
    ] {
        assert!(valid.len() <= 32);
        let parsed = AgentName::parse(valid).expect("valid agent name");
        assert_eq!(parsed.as_str(), valid);
    }

    for invalid in [
        "",
        "user",
        "1agent",
        "-agent",
        "Agent",
        "agent_1",
        "agent.1",
        "agent 1",
        "a0123456789-bcdefghijklmnopqrstuv", // 33 chars
    ] {
        assert!(
            AgentName::parse(invalid).is_err(),
            "expected {invalid:?} to be rejected"
        );
    }
}

#[test]
fn default_paths_follow_xdg_rules_without_panicking() {
    // Absolute XDG wins, even when HOME is absent.
    assert_eq!(
        default_settings_path(Some(OsStr::new("/xdg/cfg")), None),
        Ok(PathBuf::from("/xdg/cfg/tickbrew/control.json"))
    );
    assert_eq!(
        default_record_path(Some(OsStr::new("/xdg/state")), None),
        Ok(PathBuf::from("/xdg/state/tickbrew/control.jsonl"))
    );

    // Empty or relative XDG values are ignored and fall back to HOME.
    for ignored in [None, Some(OsStr::new("")), Some(OsStr::new("relative/dir"))] {
        assert_eq!(
            default_settings_path(ignored, Some(OsStr::new("/home/alice"))),
            Ok(PathBuf::from("/home/alice/.config/tickbrew/control.json"))
        );
        assert_eq!(
            default_record_path(ignored, Some(OsStr::new("/home/alice"))),
            Ok(PathBuf::from(
                "/home/alice/.local/state/tickbrew/control.jsonl"
            ))
        );
    }

    // Missing, empty, or relative HOME without valid XDG returns MissingHome, never panics.
    for bad_home in [None, Some(OsStr::new("")), Some(OsStr::new("home/alice"))] {
        assert_eq!(
            default_settings_path(Some(OsStr::new("rel")), bad_home),
            Err(ControlPathError::MissingHome)
        );
        assert_eq!(
            default_record_path(Some(OsStr::new("")), bad_home),
            Err(ControlPathError::MissingHome)
        );
    }
}

#[test]
fn record_path_and_entry_types_cannot_carry_arbitrary_secrets() {
    assert_eq!(RecordPath::parse("client:/").to_string(), "client:/");
    assert_eq!(
        RecordPath::parse("client:/session").to_string(),
        "client:/session"
    );
    assert_eq!(
        RecordPath::parse("client:/window").to_string(),
        "client:/window"
    );
    assert_eq!(RecordPath::parse("client:/clx").to_string(), "client:/clx");
    assert_eq!(
        RecordPath::parse("client:/screen/tree").to_string(),
        "client:/screen/tree"
    );
    assert_eq!(
        RecordPath::parse("client:/screen/frame").to_string(),
        "client:/screen/frame"
    );
    assert_eq!(
        RecordPath::parse("client:/views/v-01").to_string(),
        "client:/views/v-01"
    );
    assert_eq!(
        RecordPath::parse("workspaces:/alice/main").to_string(),
        "workspaces:/alice/main"
    );
    assert_eq!(
        RecordPath::parse("workspaces:/alice/main/views/v-01").to_string(),
        "workspaces:/alice/main/views/v-01"
    );

    // Bogus/malformed paths collapse to <unknown> so tokens or bodies never enter the record.
    for bad in [
        "",
        "secret-token-value",
        "client:/views/bad id with spaces",
        "client:/views/../../etc/passwd",
        "workspaces:/../secret",
        "workspaces:/alice/main/extra/seg",
        "{\"token\":\"secret\"}",
    ] {
        assert_eq!(
            RecordPath::parse(bad),
            RecordPath::unknown(),
            "{bad:?} must collapse to unknown"
        );
        assert_eq!(RecordPath::parse(bad).to_string(), "<unknown>");
    }

    // Rule 1: any run of 32+ hex characters (after percent-decoding, any case) collapses to <unknown>: the
    // confirmation of a panic close has 32, a token 64.
    let value = "0123456789abcdef0123456789abcdef";
    let value_pct = format!("%30%31{}", &value[2..]);
    for leaky in [
        value.to_owned(),
        value.to_ascii_uppercase(),
        value_pct,
        format!("prefix-{value}-suffix"),
        format!("x_{value}_y"),
    ] {
        for raw in [
            format!("client:/views/{leaky}"),
            format!("workspaces:/alice/{leaky}"),
            format!("workspaces:/{leaky}/main"),
            format!("workspaces:/alice/main/views/{leaky}"),
            format!("workspaces:/alice/{leaky}/views/v-01"),
            format!("workspaces:/{leaky}/main/views/v-01"),
            format!("client:/{leaky}"),
        ] {
            assert_eq!(
                RecordPath::parse(&raw),
                RecordPath::unknown(),
                "leaky path {raw:?} must collapse to <unknown>"
            );
        }
        assert_eq!(RecordPath::client_view(&leaky), None, "{leaky}");
        assert_eq!(RecordPath::workspace("alice", &leaky), None, "{leaky}");
        assert_eq!(
            RecordPath::workspace_view("alice", "main", &leaky),
            None,
            "{leaky}"
        );
    }
    // What the client itself makes is kept: view ids are hyphenated UUIDs, and a run of 31 is not the limit.
    for kept in [
        "client:/views/01234567-89ab-cdef-0123-456789abcdef".to_owned(),
        "workspaces:/alice/main/views/ffffffff-ffff-4fff-bfff-ffffffffffff".to_owned(),
        format!("client:/views/{}", &value[1..]),
    ] {
        assert_eq!(RecordPath::parse(&kept).to_string(), kept);
    }
    let token = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let token_upper = token.to_ascii_uppercase();
    let token_pct = format!("%30%31{}%65%66", &token[2..62]);
    let token_pct_upper = format!("%30%31{}%45%46", &token_upper[2..62]);
    for leaky in [
        format!("client:/views/{token}"),
        format!("workspaces:/alice/{token}"),
        format!("workspaces:/{token}/main"),
        format!("workspaces:/alice/prefix-{token}-suffix"),
        format!("workspaces:/alice/{token_upper}"),
        format!("workspaces:/alice/pre_{token_upper}_post"),
        format!("workspaces:/alice/{token_pct}"),
        format!("workspaces:/alice/pre-{token_pct_upper}-post"),
    ] {
        assert_eq!(
            RecordPath::parse(&leaky),
            RecordPath::unknown(),
            "leaky path {leaky:?} must collapse to <unknown>"
        );
    }
    assert_eq!(RecordPath::client_view(token), None);
    assert_eq!(RecordPath::workspace("alice", token), None);
    assert_eq!(RecordPath::workspace("alice", &token_pct), None);

    // Rule 2: user and workspace segments accept up to 512 characters (bounded total length),
    // while rule 1 still rejects 32+ hex runs inside them.
    let encoded_ws_100 = "my%20workspace%20".repeat(6); // 102 chars
    assert!(encoded_ws_100.len() > 64 && encoded_ws_100.len() <= 512);
    let p_100 = format!("workspaces:/alice/{encoded_ws_100}");
    assert_eq!(RecordPath::parse(&p_100).to_string(), p_100);

    let seg_512 = "w".repeat(512);
    let user_512 = "u".repeat(512);
    let p_512 = format!("workspaces:/{user_512}/{seg_512}");
    assert_eq!(RecordPath::parse(&p_512).to_string(), p_512);

    let seg_513 = "w".repeat(513);
    assert_eq!(
        RecordPath::parse(&format!("workspaces:/alice/{seg_513}")),
        RecordPath::unknown()
    );
    assert_eq!(
        RecordPath::parse(&format!("workspaces:/{seg_513}/main")),
        RecordPath::unknown()
    );
    let long_with_token = format!("{}-{token}-{}", "w".repeat(100), "z".repeat(100));
    assert!(long_with_token.len() <= 512);
    assert_eq!(
        RecordPath::parse(&format!("workspaces:/alice/{long_with_token}")),
        RecordPath::unknown()
    );

    // Round-trip a RecordEntry through JSON to verify all required fields.
    let agent = AgentName::parse("helper").unwrap();
    let entry = RecordEntry::dispatched(
        1_765_000_000_123_456_789,
        4242,
        agent,
        RecordPath::client_clx(),
        RecordOperation::ClxConfirm,
        vec![req(ControlModule::Clx, ControlRight::Execute)],
    );
    let val = serde_json::to_value(&entry).unwrap();
    assert_eq!(val["time"], 1_765_000_000_123_456_789_u64);
    assert_eq!(val["client"], 4242);
    assert_eq!(val["event"], "dispatched");
    assert_eq!(val["agent"], "helper");
    assert_eq!(val["path"], "client:/clx");
    assert_eq!(val["operation"], "clx_confirm");
    assert_eq!(val["rights_used"], serde_json::json!(["clx:x"]));
    assert_eq!(val["result"], "dispatched");
}

// ============================================================================
// 4. Settings file & Record tests (Unix)
// ============================================================================

#[cfg(unix)]
mod unix_tests {
    use super::*;
    use std::{
        fs::{self, Permissions},
        os::unix::fs::{PermissionsExt, symlink},
        sync::{Arc, Barrier},
        thread,
    };

    const DIGEST_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const DIGEST_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn write_mode_600(path: &std::path::Path, content: &[u8]) {
        fs::write(path, content).unwrap();
        fs::set_permissions(path, Permissions::from_mode(0o600)).unwrap();
    }

    fn mode_of(path: &std::path::Path) -> u32 {
        fs::symlink_metadata(path).unwrap().permissions().mode() & 0o7777
    }

    #[test]
    fn settings_missing_vs_loaded_and_mutations_and_auth_and_debug_redaction() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("tickbrew").join("control.json");
        let store = ControlSettingsFile::new(&path);

        // Missing directory & file -> Missing (distinct from Invalid).
        let snap0 = store.load().unwrap();
        assert_eq!(snap0.load, SettingsLoad::Missing);
        assert!(!snap0.stamp.has_changed(&path));

        // Adding first agent creates directory (0700) and file (0600).
        let helper = AgentName::parse("helper").unwrap();
        let token_helper = store.add_agent(&helper).unwrap();
        assert_eq!(token_helper.as_str().len(), 64);
        assert!(
            token_helper
                .as_str()
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        );
        assert_eq!(mode_of(path.parent().unwrap()), 0o700);
        assert_eq!(mode_of(&path), 0o600);
        assert!(snap0.stamp.has_changed(&path));

        // Verify stored SHA-256 is the digest of the 32 decoded bytes of the token (not the 64 ASCII hex bytes).
        let raw_json: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(raw_json["schema"], CONTROL_SETTINGS_SCHEMA);
        let stored_digest = raw_json["agents"]["helper"]["token_sha256"]
            .as_str()
            .unwrap()
            .to_owned();
        let mut token_bytes = [0u8; 32];
        for (i, slot) in token_bytes.iter_mut().enumerate() {
            *slot = u8::from_str_radix(&token_helper.as_str()[2 * i..2 * i + 2], 16).unwrap();
        }
        let expected_digest: String = ring::digest::digest(&ring::digest::SHA256, &token_bytes)
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(stored_digest, expected_digest);

        // Debug of token and settings never prints token or digest.
        let token_dbg = format!("{token_helper:?}");
        assert!(!token_dbg.contains(token_helper.as_str()));

        // Reload and verify default rights are `---` everywhere.
        let snap1 = store.load().unwrap();
        let SettingsLoad::Loaded(settings) = &snap1.load else {
            panic!("expected loaded settings, got {:?}", snap1.load);
        };
        let settings_dbg = format!("{settings:?}");
        assert!(!settings_dbg.contains(&stored_digest));
        assert!(!settings_dbg.contains(token_helper.as_str()));

        let grant = settings.agent(&helper).unwrap();
        for m in ControlModule::ALL {
            assert_eq!(grant.rights(m), ControlRights::NONE);
        }

        // Authentication succeeds for exact token and fails for wrong / uppercase / malformed tokens.
        assert_eq!(settings.authenticate(token_helper.as_str()), Some(&helper));
        assert_eq!(
            settings.authenticate(&token_helper.as_str().to_ascii_uppercase()),
            None
        );
        assert_eq!(settings.authenticate(DIGEST_A), None);
        assert_eq!(settings.authenticate("not-a-token"), None);
        assert_eq!(settings.authenticate(""), None);

        // Add a second agent and verify both authenticate cleanly.
        let watcher = AgentName::parse("watcher").unwrap();
        let token_watcher = store.add_agent(&watcher).unwrap();
        assert_ne!(token_helper.as_str(), token_watcher.as_str());

        // Set module rights, revoke one, revoke all, remove agent.
        store
            .set_module_rights(&helper, ControlModule::Workspace, "rw-".parse().unwrap())
            .unwrap();
        store
            .set_module_rights(&helper, ControlModule::Chart, "r--".parse().unwrap())
            .unwrap();
        store
            .set_module_rights(&helper, ControlModule::Clx, "--x".parse().unwrap())
            .unwrap();

        let snap2 = store.load().unwrap();
        // Same-second atomic rename must be detected by stamp.
        assert!(snap1.stamp.has_changed(&path));
        assert!(!snap2.stamp.has_changed(&path));

        let SettingsLoad::Loaded(s2) = snap2.load else {
            panic!("expected loaded");
        };
        assert_eq!(s2.authenticate(token_helper.as_str()), Some(&helper));
        assert_eq!(s2.authenticate(token_watcher.as_str()), Some(&watcher));
        let g = s2.agent(&helper).unwrap();
        assert_eq!(g.rights(ControlModule::Workspace).as_str(), "rw-");
        assert_eq!(g.rights(ControlModule::Chart).as_str(), "r--");
        assert_eq!(g.rights(ControlModule::Clx).as_str(), "--x");

        // Revoke one module.
        store.revoke(&helper, Some(ControlModule::Chart)).unwrap();
        let SettingsLoad::Loaded(s3) = store.load().unwrap().load else {
            panic!("expected loaded");
        };
        let g3 = s3.agent(&helper).unwrap();
        assert_eq!(g3.rights(ControlModule::Workspace).as_str(), "rw-");
        assert_eq!(g3.rights(ControlModule::Chart), ControlRights::NONE);
        assert_eq!(g3.rights(ControlModule::Clx).as_str(), "--x");

        // Revoke all modules of helper (agent stays).
        store.revoke(&helper, None).unwrap();
        let SettingsLoad::Loaded(s4) = store.load().unwrap().load else {
            panic!("expected loaded");
        };
        let g4 = s4.agent(&helper).unwrap();
        for m in ControlModule::ALL {
            assert_eq!(g4.rights(m), ControlRights::NONE);
        }
        assert_eq!(s4.authenticate(token_helper.as_str()), Some(&helper));

        // Remove helper: token stops authenticating; watcher remains.
        store.remove_agent(&helper).unwrap();
        let SettingsLoad::Loaded(s5) = store.load().unwrap().load else {
            panic!("expected loaded");
        };
        assert_eq!(s5.agent(&helper), None);
        assert_eq!(s5.authenticate(token_helper.as_str()), None);
        assert_eq!(s5.authenticate(token_watcher.as_str()), Some(&watcher));
        assert_eq!(mode_of(&path), 0o600);
    }

    #[test]
    fn settings_opaque_agent_token_digest_distinguishes_readded_agent_and_keeps_rights_edits_equal()
    {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("tickbrew").join("control.json");
        let store = ControlSettingsFile::new(&path);
        let helper = AgentName::parse("helper").unwrap();
        let other = AgentName::parse("other").unwrap();

        let tok1 = store.add_agent(&helper).unwrap();
        let raw1: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let digest1_hex = raw1["agents"]["helper"]["token_sha256"]
            .as_str()
            .unwrap()
            .to_owned();

        let SettingsLoad::Loaded(s1) = store.load().unwrap().load else {
            panic!("expected loaded");
        };
        let d1 = s1.agent_token_digest(&helper).unwrap().clone();
        assert_eq!(s1.agent_token_digest(&other), None);

        // Debug must never reveal the token or its digest.
        let dbg = format!("{d1:?}");
        assert!(!dbg.contains(tok1.as_str()));
        assert!(!dbg.contains(&digest1_hex));

        // Changing rights keeps the opaque credential equal.
        store
            .set_module_rights(&helper, ControlModule::Chart, ControlRights::READ)
            .unwrap();
        let SettingsLoad::Loaded(s2) = store.load().unwrap().load else {
            panic!("expected loaded");
        };
        let d2 = s2.agent_token_digest(&helper).unwrap().clone();
        assert_eq!(d1, d2);

        store.revoke(&helper, None).unwrap();
        let SettingsLoad::Loaded(s3) = store.load().unwrap().load else {
            panic!("expected loaded");
        };
        let d3 = s3.agent_token_digest(&helper).unwrap().clone();
        assert_eq!(d1, d3);

        // Remove and re-add under the same name -> opaque credential differs.
        store.remove_agent(&helper).unwrap();
        let tok2 = store.add_agent(&helper).unwrap();
        assert_ne!(tok1.as_str(), tok2.as_str());
        let SettingsLoad::Loaded(s4) = store.load().unwrap().load else {
            panic!("expected loaded");
        };
        let d4 = s4.agent_token_digest(&helper).unwrap().clone();
        assert_ne!(d1, d4);
    }

    #[test]
    fn settings_stamp_detects_rename_chmod_vanish_symlink_and_dir_chmod() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("cfg");
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();
        let path = dir.join("control.json");
        let store = ControlSettingsFile::new(&path);

        let a = AgentName::parse("alpha").unwrap();
        store.add_agent(&a).unwrap();

        let snap = store.load().unwrap();
        assert!(!snap.stamp.has_changed(&path));

        // Same-second atomic rename (grant change).
        store
            .set_module_rights(&a, ControlModule::Chart, ControlRights::READ)
            .unwrap();
        assert!(snap.stamp.has_changed(&path));

        // Chmod file.
        let snap2 = store.load().unwrap();
        assert!(!snap2.stamp.has_changed(&path));
        fs::set_permissions(&path, Permissions::from_mode(0o644)).unwrap();
        assert!(snap2.stamp.has_changed(&path));
        fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();

        // Vanish (delete file).
        let snap3 = store.load().unwrap();
        assert!(!snap3.stamp.has_changed(&path));
        fs::remove_file(&path).unwrap();
        assert!(snap3.stamp.has_changed(&path));
        assert_eq!(store.load().unwrap().load, SettingsLoad::Missing);

        // Parent directory chmod.
        store.add_agent(&a).unwrap();
        let snap4 = store.load().unwrap();
        assert!(!snap4.stamp.has_changed(&path));
        fs::set_permissions(&dir, Permissions::from_mode(0o777)).unwrap();
        assert!(snap4.stamp.has_changed(&path));
        fs::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();

        // Probe directly matches load stamp.
        let snap5 = store.load().unwrap();
        assert_eq!(SettingsStamp::probe(&path), snap5.stamp);
    }

    #[test]
    fn settings_strict_load_rejects_every_invalid_json_and_never_leaks_digest() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("cfg");
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();
        let path = dir.join("control.json");
        let store = ControlSettingsFile::new(&path);

        // Sanity baseline: valid JSON loads cleanly in this directory.
        write_mode_600(
            &path,
            format!(
                r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","modules":{{"workspace":"rw-"}}}}}}}}"#
            )
            .as_bytes(),
        );
        assert!(matches!(
            store.load().unwrap().load,
            SettingsLoad::Loaded(_)
        ));

        let bad_upper_digest = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let bad_short_digest = "deadbeefdeadbeefdeadbeef";

        let cases: Vec<(&str, String, &str)> = vec![
            ("empty file", "".to_owned(), "EOF"),
            ("truncated json", "{not json".to_owned(), "key"),
            (
                "trailing data",
                r#"{"schema":1,"agents":{}} {}"#.to_owned(),
                "trailing",
            ),
            ("missing schema", r#"{"agents":{}}"#.to_owned(), "schema"),
            (
                "schema 0",
                r#"{"schema":0,"agents":{}}"#.to_owned(),
                "schema",
            ),
            (
                "schema 2",
                r#"{"schema":2,"agents":{}}"#.to_owned(),
                "schema",
            ),
            (
                "schema string",
                r#"{"schema":"1","agents":{}}"#.to_owned(),
                "schema",
            ),
            (
                "schema float",
                r#"{"schema":1.0,"agents":{}}"#.to_owned(),
                "schema",
            ),
            ("missing agents", r#"{"schema":1}"#.to_owned(), "agents"),
            (
                "agents array",
                r#"{"schema":1,"agents":[]}"#.to_owned(),
                "agents",
            ),
            (
                "unknown top key",
                r#"{"schema":1,"agents":{},"extra":true}"#.to_owned(),
                "unknown",
            ),
            (
                "duplicate top key schema",
                r#"{"schema":1,"schema":1,"agents":{}}"#.to_owned(),
                "duplicate",
            ),
            (
                "duplicate top key agents",
                r#"{"schema":1,"agents":{},"agents":{}}"#.to_owned(),
                "duplicate",
            ),
            (
                "duplicate agent key",
                format!(
                    r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","modules":{{}}}},"alpha":{{"token_sha256":"{DIGEST_B}","modules":{{}}}}}}}}"#
                ),
                "duplicate",
            ),
            (
                "duplicate agent field token_sha256",
                format!(
                    r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","token_sha256":"{DIGEST_B}","modules":{{}}}}}}}}"#
                ),
                "duplicate",
            ),
            (
                "duplicate agent field modules",
                format!(
                    r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","modules":{{}},"modules":{{}}}}}}}}"#
                ),
                "duplicate",
            ),
            (
                "duplicate module key",
                format!(
                    r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","modules":{{"chart":"r--","chart":"rw-"}}}}}}}}"#
                ),
                "duplicate",
            ),
            (
                "unknown agent key",
                format!(
                    r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","modules":{{}},"extra":1}}}}}}"#
                ),
                "unknown",
            ),
            (
                "missing token_sha256",
                r#"{"schema":1,"agents":{"alpha":{"modules":{}}}}"#.to_owned(),
                "token_sha256",
            ),
            (
                "missing modules",
                format!(r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}"}}}}}}"#),
                "modules",
            ),
            (
                "unknown module",
                format!(
                    r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","modules":{{"unknown":"r--"}}}}}}}}"#
                ),
                "unknown module",
            ),
            (
                "malformed right",
                format!(
                    r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","modules":{{"chart":"rw"}}}}}}}}"#
                ),
                "malformed rights",
            ),
            (
                "swapped right order",
                format!(
                    r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","modules":{{"chart":"xwr"}}}}}}}}"#
                ),
                "malformed rights",
            ),
            (
                "uppercase digest",
                format!(
                    r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{bad_upper_digest}","modules":{{}}}}}}}}"#
                ),
                "token_sha256",
            ),
            (
                "short digest",
                format!(
                    r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{bad_short_digest}","modules":{{}}}}}}}}"#
                ),
                "token_sha256",
            ),
            (
                "non-string digest",
                r#"{"schema":1,"agents":{"alpha":{"token_sha256":12345,"modules":{}}}}"#.to_owned(),
                "token_sha256",
            ),
            (
                "repeated digest across two agents",
                format!(
                    r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","modules":{{}}}},"beta":{{"token_sha256":"{DIGEST_A}","modules":{{}}}}}}}}"#
                ),
                "duplicate token digest",
            ),
            (
                "reserved agent name user",
                format!(
                    r#"{{"schema":1,"agents":{{"user":{{"token_sha256":"{DIGEST_A}","modules":{{}}}}}}}}"#
                ),
                "reserved",
            ),
            (
                "invalid agent name starting with digit",
                format!(
                    r#"{{"schema":1,"agents":{{"1bot":{{"token_sha256":"{DIGEST_A}","modules":{{}}}}}}}}"#
                ),
                "agent",
            ),
        ];

        for (label, raw, expected_substr) in cases {
            write_mode_600(&path, raw.as_bytes());
            let snap = store.load().unwrap();
            match snap.load {
                SettingsLoad::Invalid(reason) => {
                    assert!(
                        !reason.contains("directory has mode"),
                        "{label}: rejected for directory mode instead of JSON rule: {reason}"
                    );
                    assert!(
                        reason.contains(expected_substr),
                        "{label}: expected reason containing {expected_substr:?}, got {reason:?}"
                    );
                    assert!(
                        !reason.contains(DIGEST_A),
                        "{label}: error leaked DIGEST_A: {reason}"
                    );
                    assert!(
                        !reason.contains(DIGEST_B),
                        "{label}: error leaked DIGEST_B: {reason}"
                    );
                    assert!(
                        !reason.contains(bad_upper_digest),
                        "{label}: error leaked uppercase digest: {reason}"
                    );
                    assert!(
                        !reason.contains(bad_short_digest),
                        "{label}: error leaked short digest: {reason}"
                    );
                }
                other => panic!("{label}: expected Invalid, got {other:?}"),
            }
        }

        // Non-UTF-8 bytes also produce Invalid.
        write_mode_600(&path, &[0xff, 0xfe, 0xfd]);
        assert!(matches!(
            store.load().unwrap().load,
            SettingsLoad::Invalid(_)
        ));

        // Explicit "---" right is valid and equals ControlRights::NONE.
        write_mode_600(
            &path,
            format!(
                r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","modules":{{"chart":"---"}}}}}}}}"#
            )
            .as_bytes(),
        );
        let load = store.load().unwrap().load;
        let SettingsLoad::Loaded(settings) = load else {
            panic!("explicit --- must be accepted, got {load:?}");
        };
        let alpha = AgentName::parse("alpha").unwrap();
        assert_eq!(
            settings.agent(&alpha).unwrap().rights(ControlModule::Chart),
            ControlRights::NONE
        );
    }

    #[test]
    fn settings_strict_load_rejects_fs_violations_links_modes_fifo_and_dir_perms() {
        let tmp = tempfile::tempdir().unwrap();
        let valid_json = format!(
            r#"{{"schema":1,"agents":{{"alpha":{{"token_sha256":"{DIGEST_A}","modules":{{}}}}}}}}"#
        );

        // 1. Wider file modes rejected; 0400 accepted.
        let mode_dir = tmp.path().join("modes");
        fs::create_dir(&mode_dir).unwrap();
        fs::set_permissions(&mode_dir, Permissions::from_mode(0o700)).unwrap();
        let mode_file = mode_dir.join("control.json");
        write_mode_600(&mode_file, valid_json.as_bytes());
        let mode_store = ControlSettingsFile::new(&mode_file);
        assert!(matches!(
            mode_store.load().unwrap().load,
            SettingsLoad::Loaded(_)
        ));
        for wide in [0o640, 0o644, 0o604, 0o660, 0o700] {
            fs::set_permissions(&mode_file, Permissions::from_mode(wide)).unwrap();
            assert!(
                matches!(mode_store.load().unwrap().load, SettingsLoad::Invalid(_)),
                "mode {wide:04o} must be rejected"
            );
        }
        fs::set_permissions(&mode_file, Permissions::from_mode(0o400)).unwrap();
        assert!(matches!(
            mode_store.load().unwrap().load,
            SettingsLoad::Loaded(_)
        ));
        fs::set_permissions(&mode_file, Permissions::from_mode(0o600)).unwrap();

        // 2. Symlink to valid file -> Invalid.
        let real_target = tmp.path().join("real.json");
        write_mode_600(&real_target, valid_json.as_bytes());
        let sym_path = mode_dir.join("sym.json");
        symlink(&real_target, &sym_path).unwrap();
        assert!(matches!(
            ControlSettingsFile::new(&sym_path).load().unwrap().load,
            SettingsLoad::Invalid(_)
        ));

        // 3. Dangling symlink -> Invalid (NOT Missing).
        let dangling = mode_dir.join("dangling.json");
        symlink(tmp.path().join("does-not-exist"), &dangling).unwrap();
        assert!(matches!(
            ControlSettingsFile::new(&dangling).load().unwrap().load,
            SettingsLoad::Invalid(_)
        ));

        // 4. Hard link (nlink == 2) -> Invalid.
        let hard_a = mode_dir.join("hard-a.json");
        let hard_b = mode_dir.join("hard-b.json");
        write_mode_600(&hard_a, valid_json.as_bytes());
        fs::hard_link(&hard_a, &hard_b).unwrap();
        assert!(matches!(
            ControlSettingsFile::new(&hard_a).load().unwrap().load,
            SettingsLoad::Invalid(_)
        ));

        // 5. Directory at settings path -> Invalid.
        let dir_as_file = mode_dir.join("as-dir.json");
        fs::create_dir(&dir_as_file).unwrap();
        fs::set_permissions(&dir_as_file, Permissions::from_mode(0o700)).unwrap();
        assert!(matches!(
            ControlSettingsFile::new(&dir_as_file).load().unwrap().load,
            SettingsLoad::Invalid(_)
        ));

        // 6. FIFO at settings path -> Invalid without blocking.
        let fifo_path = mode_dir.join("as-fifo.json");
        rustix::fs::mknodat(
            rustix::fs::CWD,
            &fifo_path,
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
            0,
        )
        .unwrap();
        assert!(matches!(
            ControlSettingsFile::new(&fifo_path).load().unwrap().load,
            SettingsLoad::Invalid(_)
        ));

        // 7. Parent directory is a symlink -> Invalid.
        let sym_dir = tmp.path().join("sym-dir");
        symlink(&mode_dir, &sym_dir).unwrap();
        assert!(matches!(
            ControlSettingsFile::new(sym_dir.join("control.json"))
                .load()
                .unwrap()
                .load,
            SettingsLoad::Invalid(_)
        ));

        // 8. Parent directory writable by group or others -> Invalid; 0755 accepted.
        let perm_dir = tmp.path().join("perm-dir");
        fs::create_dir(&perm_dir).unwrap();
        let perm_file = perm_dir.join("control.json");
        write_mode_600(&perm_file, valid_json.as_bytes());
        let perm_store = ControlSettingsFile::new(&perm_file);
        for bad_dir_mode in [0o720, 0o702, 0o770, 0o775, 0o777] {
            fs::set_permissions(&perm_dir, Permissions::from_mode(bad_dir_mode)).unwrap();
            assert!(
                matches!(perm_store.load().unwrap().load, SettingsLoad::Invalid(_)),
                "dir mode {bad_dir_mode:04o} must be rejected"
            );
        }
        fs::set_permissions(&perm_dir, Permissions::from_mode(0o755)).unwrap();
        assert!(matches!(
            perm_store.load().unwrap().load,
            SettingsLoad::Loaded(_)
        ));
    }

    #[test]
    fn settings_failed_change_leaves_old_file_intact_and_refuses_invalid_file() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("cfg");
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();
        let path = dir.join("control.json");
        let store = ControlSettingsFile::new(&path);

        let alpha = AgentName::parse("alpha").unwrap();
        let beta = AgentName::parse("beta").unwrap();
        let token = store.add_agent(&alpha).unwrap();
        let before = fs::read(&path).unwrap();

        // Adding duplicate agent fails and leaves file untouched, with human-readable agent name.
        let dup_err = store.add_agent(&alpha).unwrap_err();
        assert!(matches!(dup_err, SettingsError::AgentAlreadyExists(_)));
        assert_eq!(dup_err.to_string(), "agent \"alpha\" already exists");
        assert!(!dup_err.to_string().contains("AgentName"));
        assert_eq!(fs::read(&path).unwrap(), before);

        // Removing / granting / revoking missing agent fails and leaves file untouched.
        let missing_err = store.remove_agent(&beta).unwrap_err();
        assert!(matches!(missing_err, SettingsError::AgentNotFound(_)));
        assert_eq!(missing_err.to_string(), "agent \"beta\" does not exist");
        assert!(!missing_err.to_string().contains("AgentName"));
        assert!(matches!(
            store.set_module_rights(&beta, ControlModule::Chart, ControlRights::READ),
            Err(SettingsError::AgentNotFound(_))
        ));
        assert!(matches!(
            store.revoke(&beta, None),
            Err(SettingsError::AgentNotFound(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), before);

        // Corrupt the file -> every mutation refuses and leaves the bytes untouched.
        let broken = b"{broken json\n";
        write_mode_600(&path, broken);
        assert!(matches!(
            store.add_agent(&beta),
            Err(SettingsError::Invalid(_))
        ));
        assert!(matches!(
            store.remove_agent(&alpha),
            Err(SettingsError::Invalid(_))
        ));
        assert!(matches!(
            store.set_module_rights(&alpha, ControlModule::Chart, ControlRights::READ),
            Err(SettingsError::Invalid(_))
        ));
        assert!(matches!(
            store.revoke(&alpha, None),
            Err(SettingsError::Invalid(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), broken);

        // Restore valid file, then force write failures that do not rely on directory write
        // permissions (which root bypasses):
        // 1) A lock file with wide mode fails before touching control.json.
        write_mode_600(&path, &before);
        let lock_path = dir.join("control.json.lock");
        fs::set_permissions(&lock_path, Permissions::from_mode(0o644)).unwrap();
        let err = store.add_agent(&beta);
        fs::set_permissions(&lock_path, Permissions::from_mode(0o600)).unwrap();
        assert!(matches!(err, Err(SettingsError::Invalid(_))));
        assert_eq!(fs::read(&path).unwrap(), before);

        // 2) An atomic temp-file creation failure (ENAMETOOLONG on `.uuid.tmp`, fails even as root)
        //    leaves the existing settings file completely intact.
        let long_path = dir.join("s".repeat(240));
        write_mode_600(&long_path, &before);
        let long_store = ControlSettingsFile::new(&long_path);
        let long_err = long_store.add_agent(&beta);
        assert!(matches!(long_err, Err(SettingsError::Io(_))));
        assert_eq!(fs::read(&long_path).unwrap(), before);
        let SettingsLoad::Loaded(long_loaded) = long_store.load().unwrap().load else {
            panic!("old long-named file must remain valid");
        };
        assert_eq!(long_loaded.authenticate(token.as_str()), Some(&alpha));

        let SettingsLoad::Loaded(loaded) = store.load().unwrap().load else {
            panic!("old file must remain valid");
        };
        assert_eq!(loaded.authenticate(token.as_str()), Some(&alpha));
    }

    #[test]
    fn settings_concurrent_add_agents_from_two_threads_loses_none() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("tickbrew").join("control.json");
        let barrier = Arc::new(Barrier::new(2));

        let mut handles = Vec::new();
        for t in 0..2 {
            let p = path.clone();
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                let store = ControlSettingsFile::new(p);
                let mut added = Vec::new();
                b.wait();
                for i in 0..8 {
                    let name = AgentName::parse(&format!("worker-{t}-{i}")).unwrap();
                    let tok = store.add_agent(&name).unwrap();
                    added.push((name, tok));
                }
                added
            }));
        }

        let mut all = Vec::new();
        for h in handles {
            all.extend(h.join().unwrap());
        }
        assert_eq!(all.len(), 16);

        let store = ControlSettingsFile::new(&path);
        assert_eq!(mode_of(&path), 0o600);
        let SettingsLoad::Loaded(settings) = store.load().unwrap().load else {
            panic!("expected valid settings after concurrent adds");
        };
        assert_eq!(settings.agent_count(), 16);
        for (name, tok) in &all {
            assert_eq!(settings.authenticate(tok.as_str()), Some(name));
        }
    }

    #[test]
    fn record_writes_all_event_kinds_enforces_security_and_recovers_cut_line() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("state").join("control.jsonl");
        let rec = ControlRecord::new(&path);
        let agent = AgentName::parse("helper").unwrap();
        let pid = std::process::id();

        let entries = vec![
            RecordEntry::connection(100, pid, Some(agent.clone()), RecordResult::Connected),
            RecordEntry::refusal(
                101,
                pid,
                Some(agent.clone()),
                Some(RecordPath::client_clx()),
                RecordOperation::ClxConfirm,
                vec![req(ControlModule::Clx, ControlRight::Execute)],
                RecordResult::Forbidden,
            ),
            RecordEntry::dispatched(
                102,
                pid,
                agent.clone(),
                RecordPath::client_window(),
                RecordOperation::SetTheme,
                vec![req(ControlModule::Workspace, ControlRight::Write)],
            ),
            RecordEntry::outcome(
                103,
                pid,
                agent.clone(),
                RecordPath::client_window(),
                RecordOperation::SetTheme,
                vec![req(ControlModule::Workspace, ControlRight::Write)],
                RecordResult::Ok,
            ),
        ];

        for e in &entries {
            rec.append(e).unwrap();
        }
        assert_eq!(mode_of(path.parent().unwrap()), 0o700);
        assert_eq!(mode_of(&path), 0o600);

        let raw = fs::read_to_string(&path).unwrap();
        let parsed: Vec<RecordEntry> = raw
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(parsed, entries);

        // Cut line (crash mid-write without trailing newline) must not spoil the next line.
        {
            use std::io::Write;
            let mut f = fs::OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(br#"{"time":104,"client":1,"event":"dispat"#)
                .unwrap();
        }
        let after_cut = RecordEntry::dispatched(
            105,
            pid,
            agent.clone(),
            RecordPath::client_session(),
            RecordOperation::SelectAccount,
            vec![
                req(ControlModule::Workspace, ControlRight::Write),
                req(ControlModule::Session, ControlRight::Write),
            ],
        );
        rec.append(&after_cut).unwrap();

        let lines: Vec<String> = fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines.len(), 6);
        // Line 5 (index 4) is the old cut fragment; line 6 (index 5) is whole and valid JSON.
        assert!(serde_json::from_str::<RecordEntry>(&lines[4]).is_err());
        assert_eq!(
            serde_json::from_str::<RecordEntry>(&lines[5]).unwrap(),
            after_cut
        );

        // Wider mode on control.jsonl -> refused with RecordError::Invalid (dispatched returns error).
        fs::set_permissions(&path, Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(
            rec.append(&after_cut),
            Err(RecordError::Invalid(_))
        ));
        fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();

        // Symlink record file -> refused.
        let sym = tmp.path().join("state").join("sym.jsonl");
        symlink(&path, &sym).unwrap();
        assert!(matches!(
            ControlRecord::new(&sym).append(&after_cut),
            Err(RecordError::Invalid(_))
        ));

        // Group/other-writable parent dir -> refused.
        let bad_dir = tmp.path().join("bad-state");
        fs::create_dir(&bad_dir).unwrap();
        fs::set_permissions(&bad_dir, Permissions::from_mode(0o777)).unwrap();
        assert!(matches!(
            ControlRecord::new(bad_dir.join("control.jsonl")).append(&after_cut),
            Err(RecordError::Invalid(_))
        ));

        // Paths carrying a 64-hex token (alone, embedded, uppercase, or partially percent-encoded)
        // collapse to <unknown> and never appear in the record file.
        let secret_path = tmp.path().join("state").join("secret-check.jsonl");
        let secret_rec = ControlRecord::new(&secret_path);
        let token = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let token_upper = token.to_ascii_uppercase();
        let token_pct = format!("%30%31{}%65%66", &token[2..62]);
        for raw_path in [
            format!("workspaces:/alice/{token}"),
            format!("workspaces:/alice/pre-{token}-post"),
            format!("workspaces:/alice/{token_upper}"),
            format!("workspaces:/alice/{token_pct}"),
            format!("client:/views/{token}"),
        ] {
            let entry = RecordEntry::refusal(
                200,
                pid,
                Some(agent.clone()),
                Some(RecordPath::parse(&raw_path)),
                RecordOperation::Read,
                vec![],
                RecordResult::Forbidden,
            );
            secret_rec.append(&entry).unwrap();
        }
        let secret_file = fs::read_to_string(&secret_path).unwrap();
        assert!(!secret_file.contains(token));
        assert!(!secret_file.contains(&token_upper));
        assert!(!secret_file.contains(&token_pct));
        assert!(!secret_file.contains(&token[2..62]));
        assert_eq!(secret_file.lines().count(), 5);
        for line in secret_file.lines() {
            let parsed: RecordEntry = serde_json::from_str(line).unwrap();
            assert_eq!(parsed.path, Some(RecordPath::unknown()));
        }
    }

    /// Whether `/proc/locks` shows `pid` waiting for a `FLOCK` of `lock_path`. Only the inode and the process are
    /// compared: the device of `/proc/locks` is the one of the filesystem, which on Btrfs is not the `st_dev` of the file.
    #[cfg(target_os = "linux")]
    fn lock_has_blocked_flock_waiter(lock_path: &std::path::Path, pid: u32) -> bool {
        use std::os::unix::fs::MetadataExt;

        let Ok(meta) = fs::metadata(lock_path) else {
            return false;
        };
        let expected_ino = meta.ino();
        let Ok(locks) = fs::read_to_string("/proc/locks") else {
            return false;
        };
        let pid_str = pid.to_string();
        locks.lines().any(|line| {
            let mut parts = line.split_whitespace();
            let Some(_ordinal) = parts.next() else {
                return false;
            };
            let Some(arrow) = parts.next() else {
                return false;
            };
            let Some(kind) = parts.next() else {
                return false;
            };
            let Some(_mode) = parts.next() else {
                return false;
            };
            let Some(_access) = parts.next() else {
                return false;
            };
            let Some(waiter_pid) = parts.next() else {
                return false;
            };
            let Some(dev_ino) = parts.next() else {
                return false;
            };
            if arrow != "->" || kind != "FLOCK" || waiter_pid != pid_str {
                return false;
            }
            // `major:minor:inode`
            dev_ino.rsplit(':').next().and_then(|ino| ino.parse().ok()) == Some(expected_ino)
        })
    }

    /// Replaces `path` with a copy of `content` again and again, as an atomic write does, while `body` runs.
    fn replaced_while(path: &std::path::Path, content: &[u8], body: impl FnOnce()) {
        use std::sync::atomic::{AtomicBool, Ordering};

        let next = path.with_extension("next");
        let done = AtomicBool::new(false);
        thread::scope(|scope| {
            scope.spawn(|| {
                while !done.load(Ordering::SeqCst) {
                    write_mode_600(&next, content);
                    fs::rename(&next, path).unwrap();
                }
            });
            // Also when `body` panics, so that the scope ends.
            struct Stop<'a>(&'a AtomicBool);
            impl Drop for Stop<'_> {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _stop = Stop(&done);
            body();
        });
    }

    #[test]
    fn secret_random_gives_128_or_256_bits_that_do_not_repeat() {
        let (first, second): ([u8; 16], [u8; 16]) =
            (secret_random().unwrap(), secret_random().unwrap());
        assert_ne!(first, second);
        let long: [u8; 32] = secret_random().unwrap();
        assert!(long[..16] != long[16..] && long != [0; 32]);
    }

    #[test]
    fn a_file_replaced_while_it_is_opened_is_not_taken_for_a_link() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("config");
        let path = dir.join("control.json");
        let settings = ControlSettingsFile::new(path.clone());
        settings
            .add_agent(&AgentName::parse("helper").unwrap())
            .unwrap();
        let content = fs::read(&path).unwrap();
        let SettingsLoad::Loaded(expected) = settings.load().unwrap().load else {
            panic!("the settings were not loaded before the replacing");
        };
        // A file replaced without pause may use up every attempt to open it: that refusal, and no other fault.
        let mut loaded = 0;
        replaced_while(&path, &content, || {
            for i in 0..20_000 {
                match settings.load().unwrap().load {
                    SettingsLoad::Loaded(document) => {
                        assert!(document == expected, "load {i}: {document:?}");
                        loaded += 1;
                    }
                    SettingsLoad::Invalid(cause)
                        if cause == "control settings kept being replaced while it was opened" => {}
                    other => panic!("load {i}: {other:?}"),
                }
            }
        });
        assert!(loaded >= 10_000, "only {loaded} loads of 20000");
        let after = settings.load().unwrap().load;
        assert!(
            matches!(&after, SettingsLoad::Loaded(document) if *document == expected),
            "{after:?}"
        );

        // The record too: its file is opened for each line.
        let path = tmp.path().join("state").join("control.jsonl");
        let record = ControlRecord::new(&path);
        let line = RecordEntry::refusal(
            1,
            std::process::id(),
            None,
            None,
            RecordOperation::Read,
            vec![],
            RecordResult::Forbidden,
        );
        record.append(&line).unwrap();
        let mut appended = 0;
        replaced_while(&path, b"", || {
            for i in 0..20_000 {
                match record.append(&line) {
                    Ok(()) => appended += 1,
                    Err(RecordError::Invalid(cause))
                        if cause == "control record kept being replaced while it was opened" => {}
                    Err(err) => panic!("append {i}: {err}"),
                }
            }
        });
        assert!(appended >= 10_000, "only {appended} appends of 20000");
        record.append(&line).unwrap();
    }

    #[test]
    fn record_concurrent_two_writers_produce_only_whole_lines() {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("state").join("control.jsonl");
        let rec = ControlRecord::new(&path);
        let agent = AgentName::parse("writer-0").unwrap();

        // First prove the lock deterministically: hold control.jsonl.lock from the test,
        // verify append waits on the lock without writing, then release and see the whole line.
        let first = RecordEntry::dispatched(
            900,
            10,
            agent.clone(),
            RecordPath::workspace("alice", "main").unwrap(),
            RecordOperation::Apply,
            vec![req(ControlModule::Workspace, ControlRight::Write)],
        );
        rec.append(&first).unwrap();

        let lock_path = path.with_file_name("control.jsonl.lock");
        let held_lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)
            .unwrap();
        held_lock.lock().unwrap();

        let second = RecordEntry::outcome(
            901,
            11,
            AgentName::parse("writer-1").unwrap(),
            RecordPath::workspace("alice", "main").unwrap(),
            RecordOperation::Apply,
            vec![req(ControlModule::Workspace, ControlRight::Write)],
            RecordResult::Ok,
        );
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let waiter_path = path.clone();
        let waiter_entry = second.clone();
        let waiter = thread::spawn(move || {
            started_tx.send(()).unwrap();
            ControlRecord::new(waiter_path)
                .append(&waiter_entry)
                .unwrap();
            done_tx.send(()).unwrap();
        });

        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        #[cfg(target_os = "linux")]
        {
            let deadline = Instant::now() + Duration::from_secs(5);
            while !lock_has_blocked_flock_waiter(&lock_path, std::process::id()) {
                assert!(
                    Instant::now() < deadline,
                    "append never blocked waiting on control.jsonl.lock"
                );
                thread::sleep(Duration::from_millis(2));
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            thread::sleep(Duration::from_millis(50));
        }

        // While lock is held, append must still be waiting and only the first line exists.
        assert!(done_rx.try_recv().is_err());
        let while_locked = fs::read_to_string(&path).unwrap();
        assert_eq!(while_locked.lines().count(), 1);

        // Release the lock and confirm append finishes and writes the whole second line.
        drop(held_lock);
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        waiter.join().unwrap();

        let after_unlock = fs::read_to_string(&path).unwrap();
        let initial_lines: Vec<RecordEntry> = after_unlock
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(initial_lines, vec![first, second]);

        // Also run two concurrent writers to verify 60 additional lines are all whole JSON.
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for w in 0..2_u32 {
            let p = path.clone();
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                let rec = ControlRecord::new(p);
                let agent = AgentName::parse(&format!("writer-{w}")).unwrap();
                b.wait();
                for seq in 0..30_u64 {
                    let entry = if seq % 2 == 0 {
                        RecordEntry::dispatched(
                            1_000 + seq,
                            100 + w,
                            agent.clone(),
                            RecordPath::workspace("alice", "main").unwrap(),
                            RecordOperation::Apply,
                            vec![req(ControlModule::Workspace, ControlRight::Write)],
                        )
                    } else {
                        RecordEntry::outcome(
                            1_000 + seq,
                            100 + w,
                            agent.clone(),
                            RecordPath::workspace("alice", "main").unwrap(),
                            RecordOperation::Apply,
                            vec![req(ControlModule::Workspace, ControlRight::Write)],
                            RecordResult::Ok,
                        )
                    };
                    rec.append(&entry).unwrap();
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let raw = fs::read_to_string(&path).unwrap();
        assert!(raw.ends_with('\n'));
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(lines.len(), 62);
        let mut count_0 = 0usize;
        let mut count_1 = 0usize;
        for line in &lines[2..] {
            let parsed: RecordEntry =
                serde_json::from_str(line).expect("every concurrent line must be whole valid JSON");
            assert!(matches!(
                parsed.event,
                RecordEvent::Dispatched | RecordEvent::Outcome
            ));
            match parsed.agent.unwrap().as_str() {
                "writer-0" => count_0 += 1,
                "writer-1" => count_1 += 1,
                other => panic!("unexpected agent {other}"),
            }
        }
        assert_eq!(count_0, 30);
        assert_eq!(count_1, 30);
    }

    #[test]
    fn the_lock_of_the_record_is_taken_without_waiting_and_a_loss_is_a_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.jsonl");
        let record = ControlRecord::new(&path);
        let held = record.try_lock().unwrap().expect("nobody holds it");
        assert!(record.try_lock().unwrap().is_none(), "somebody holds it");
        held.append(&RecordEntry::lost(900, 11, 3)).unwrap();
        // Writing released it.
        assert!(record.try_lock().unwrap().is_some());

        let line = fs::read_to_string(&path).unwrap();
        assert!(line.contains(r#""event":"lost""#), "{line}");
        assert!(line.contains(r#""lost":3"#), "{line}");
        let parsed: RecordEntry = serde_json::from_str(line.trim_end()).unwrap();
        assert_eq!(parsed, RecordEntry::lost(900, 11, 3));
    }
}
