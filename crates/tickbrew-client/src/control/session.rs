//! What `client:/session` says.

use serde_json::{Value, json};
use tickbrew_client_core::{Client, TokioTransport};

use crate::state::{AppState, ConnectionState, ReconnectAttempt, WorkspaceStatus};

/// The address, only once it is one a client accepts: such an address cannot carry a credential.
fn valid_address(server: &str) -> Option<&str> {
    Client::<TokioTransport>::new(server, "address-check")
        .is_ok()
        .then_some(server)
}

pub(super) fn state_of(state: &AppState) -> Value {
    let (server, user) = match &state.connection {
        ConnectionState::Connected { server, user } => (Some(server), Some(user)),
        ConnectionState::Connecting { server } | ConnectionState::Failed { server, .. } => {
            (Some(server), None)
        }
        ConnectionState::Disconnected => (None, None),
    };
    let link = match (&state.connection, &state.reconnect_attempt) {
        (ConnectionState::Connected { .. }, _) if state.is_gateway_link_lost() => "link_lost",
        (ConnectionState::Connected { .. }, ReconnectAttempt::Connecting { .. })
        | (ConnectionState::Connecting { .. }, _) => "connecting",
        (ConnectionState::Connected { .. }, ReconnectAttempt::Failed { .. })
        | (ConnectionState::Failed { .. }, _) => "failed",
        (ConnectionState::Connected { .. }, ReconnectAttempt::Idle) => "connected",
        (ConnectionState::Disconnected, _) => "offline",
    };
    let connected = matches!(state.connection, ConnectionState::Connected { .. });
    let engine = if state.is_engine_link_lost() {
        Some("link_lost")
    } else {
        state
            .engine_view
            .as_ref()
            .filter(|_| connected)
            .and_then(|view| view.current())
            .map(|status| status.state.as_str())
    };
    let (save, cause) = match &state.workspace_status {
        WorkspaceStatus::InMemory => ("memory", None),
        WorkspaceStatus::Clean => ("clean", None),
        WorkspaceStatus::Dirty { .. } => ("dirty", None),
        WorkspaceStatus::Saved => ("saved", None),
        WorkspaceStatus::Conflict(cause) => ("conflict", Some(cause.clone())),
        WorkspaceStatus::ReadOnlyNewerSchema { schema, supported } => (
            "read_only",
            Some(format!(
                "schema {schema} is newer than the supported {supported}"
            )),
        ),
        WorkspaceStatus::MovedAside { reason, .. } => ("moved_aside", Some(reason.clone())),
        WorkspaceStatus::SaveError(cause) => ("error", Some(cause.clone())),
    };
    json!({
        "server": server.and_then(|server| valid_address(server)),
        "user": user,
        "link": link,
        "engine": engine,
        "account": state.selected_account.as_deref().filter(|_| connected),
        "workspace": {
            "path": state.workspace.path,
            "save": save,
            "cause": cause,
        },
    })
}
