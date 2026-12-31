//! What `workspaces:/<user>/<workspace>` and `.../views/<id>` say and validate.

use serde_json::{Value, json};
use tickbrew_client_core::{Workspace, WorkspaceOp};

use crate::state::{AppState, ConnectionState};

pub(super) fn document_of(state: &AppState) -> Value {
    serde_json::to_value(&state.workspace).expect("workspace serializes to JSON")
}

/// Returns `(payload, watch_key)` for `workspaces:/<user>/<workspace>/views/<id>`.
///
/// `watch_key` omits `revision` so unrelated workspace edits that bump `revision` without changing
/// this view, its effective binding, or `privacy` do not emit redundant watch events.
pub(super) fn view_of(state: &AppState, view_id: &str) -> Option<(Value, Value)> {
    let view = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == view_id)?;
    let path = format!("{}/views/{}", state.workspace.path, view.id);
    let view_json = serde_json::to_value(view).expect("view serializes to JSON");
    let instrument = state.workspace.instrument_of(&view.id);
    let live = state.workspace.live.views.get(&view.id);
    let privacy =
        serde_json::to_value(&state.workspace.live.privacy).expect("privacy serializes to JSON");
    let payload = json!({
        "path": path,
        "schema": state.workspace.schema,
        "revision": state.workspace.revision,
        "view": view_json,
        "instrument": instrument,
        "live": live,
        "privacy": privacy,
    });
    let watch_key = json!({
        "path": path,
        "schema": state.workspace.schema,
        "view": view_json,
        "instrument": instrument,
        "live": live,
        "privacy": privacy,
    });
    Some((payload, watch_key))
}

/// Returns `true` if `ops` contains any `bind` or changes any group/view instrument binding.
pub(super) fn touches_bindings(workspace: &Workspace, ops: &[WorkspaceOp]) -> bool {
    if ops.iter().any(|op| matches!(op, WorkspaceOp::Bind { .. })) {
        return true;
    }
    let mut copy = workspace.clone();
    if copy.apply(ops).is_err() {
        return false;
    }
    if copy.live.bindings != workspace.live.bindings {
        return true;
    }
    for view in &workspace.layout.views {
        if workspace.instrument_of(&view.id) != copy.instrument_of(&view.id) {
            return true;
        }
    }
    for view in &copy.layout.views {
        if workspace.instrument_of(&view.id) != copy.instrument_of(&view.id) {
            return true;
        }
    }
    false
}

/// Checks that every `bind` with an instrument targets an instrument the window could bind.
pub(super) fn bind_conflict(state: &AppState, ops: &[WorkspaceOp]) -> Option<&'static str> {
    for op in ops {
        let WorkspaceOp::Bind {
            instrument: Some(instrument),
            ..
        } = op
        else {
            continue;
        };
        if !matches!(state.connection, ConnectionState::Connected { .. }) {
            return Some("there is no connected session");
        }
        if state.selected_account.is_none() {
            return Some("no account is selected");
        }
        if !state.can_bind_instrument(instrument) {
            return Some("the window cannot bind this instrument");
        }
    }
    None
}
