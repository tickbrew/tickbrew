//! HTTP and WebSocket surface: authentication, central authorization, then dispatch to a module.

use std::{path::PathBuf, sync::Arc};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, State,
        ws::rejection::WebSocketUpgradeRejection,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, Uri, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use tokio::sync::broadcast::error::RecvError;
use tower_http::services::ServeDir;

use crate::{
    Gateway,
    access::Requirement,
    error::ApiError,
    module::{Caller, Module, Op, WatchSource},
};

/// WebSocket subprotocol the server selects.
const SUBPROTOCOL: &str = "tickbrew.v1";
/// Close code of a watch whose grant was revoked.
const CLOSE_GRANT_REVOKED: u16 = 4403;
const CLOSE_RENAMED: u16 = 4410;
/// Largest request body.
const MAX_BODY: usize = 64 * 1024;

pub fn router(gateway: Arc<Gateway>, static_dir: Option<PathBuf>) -> Router {
    let api = Router::new()
        .route("/v1/whoami", get(whoami))
        .route("/v1/ns/{*path}", get(ns_get).post(ns_post))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(gateway);
    match static_dir {
        Some(dir) => api.fallback_service(ServeDir::new(dir)),
        None => api.fallback(|| async { ApiError::not_found("no such route") }),
    }
}

fn bearer_from_authorization(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("bearer")
        .then(|| token.trim())
        .filter(|t| !t.is_empty())
}

fn bearer_from_subprotocol(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .find_map(|p| p.trim().strip_prefix("bearer.").filter(|t| !t.is_empty()))
}

impl Gateway {
    /// Authenticates the caller. A `?token=` query parameter is never accepted.
    fn authenticate(
        &self,
        headers: &HeaderMap,
        uri: &Uri,
        websocket: bool,
    ) -> Result<Caller, ApiError> {
        if uri
            .query()
            .is_some_and(|q| q.split('&').any(|kv| kv.split('=').next() == Some("token")))
        {
            return Err(ApiError::unauthenticated(
                "the token query parameter is not accepted",
            ));
        }
        let token = bearer_from_authorization(headers)
            .or_else(|| {
                websocket
                    .then(|| bearer_from_subprotocol(headers))
                    .flatten()
            })
            .ok_or_else(|| ApiError::unauthenticated("missing bearer token"))?;
        let user = self
            .tokens
            .get(token)
            .ok_or_else(|| ApiError::unauthenticated("unknown token"))?;
        Ok(Caller { user: user.clone() })
    }

    /// The module behind the request path and the remainder after its prefix, with the canonical name of the
    /// object (`/<scheme>/<segment>/...`, every segment percent-encoded canonically). The path is read as it
    /// was sent, so an encoded `/` (`%2F`) stays inside its segment (`docs/namespace-v2.md` § Syntax).
    fn route(&self, uri: &Uri) -> Result<(Arc<dyn Module>, String, String), ApiError> {
        let raw = uri
            .path()
            .strip_prefix("/v1/ns/")
            .ok_or_else(|| ApiError::not_found("no such path"))?;
        let full = format!("/{}", crate::names::canonical_segments(raw)?.join("/"));
        let module = self
            .modules
            .iter()
            .find(|m| crate::access::covers(m.prefix(), &full))
            .ok_or_else(|| ApiError::not_found("no module serves this path"))?;
        let sub = full[module.prefix().len()..].to_owned();
        Ok((Arc::clone(module), sub, full))
    }
}

async fn whoami(
    State(gw): State<Arc<Gateway>>,
    headers: HeaderMap,
    uri: Uri,
) -> Result<Json<Value>, ApiError> {
    let caller = gw.authenticate(&headers, &uri, false)?;
    Ok(Json(json!({"user": caller.user})))
}

async fn ns_get(
    State(gw): State<Arc<Gateway>>,
    headers: HeaderMap,
    uri: Uri,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Result<Response, ApiError> {
    // A plain GET is a `read`; only a well-formed upgrade request is a `watch`.
    let ws = ws.ok();
    let caller = gw.authenticate(&headers, &uri, ws.is_some())?;
    let (module, sub, full) = gw.route(&uri)?;
    let op = if ws.is_some() { Op::Watch } else { Op::Read };
    let need = module.requirement(&sub, op, None)?;
    // Subscribe before deciding, so a revocation between the decision and the watch cannot be missed.
    let revocations = gw.access.subscribe_revocations();
    gw.access.authorize(&caller.user, &full, need)?;
    match ws {
        None => Ok(Json(
            module
                .read(&caller, &sub, uri.query().unwrap_or_default())
                .await?,
        )
        .into_response()),
        Some(ws) => {
            let source = module.watch(&caller, &sub).await?;
            // Decide again after the snapshot was taken: a grant revoked meanwhile must not get it.
            gw.access.authorize(&caller.user, &full, need)?;
            let session = Session {
                gateway: gw,
                caller,
                path: full,
                need,
                source,
                revocations,
            };
            Ok(ws
                .protocols([SUBPROTOCOL])
                .max_message_size(MAX_BODY)
                .on_upgrade(|socket| session.run(socket)))
        }
    }
}

async fn ns_post(
    State(gw): State<Arc<Gateway>>,
    headers: HeaderMap,
    uri: Uri,
    body: Bytes,
) -> Result<Response, ApiError> {
    let caller = gw.authenticate(&headers, &uri, false)?;
    let (module, sub, full) = gw.route(&uri)?;
    // A module may demand a right before the body is looked at, so a malformed body cannot tell an unknown id
    // from another user's resource.
    if let Some(pre) = module.exec_precheck(&sub) {
        gw.access.authorize(&caller.user, &full, pre)?;
    }
    let body: Value = serde_json::from_slice(&body)
        .ok()
        .filter(|v: &Value| v.get("op").is_some_and(Value::is_string))
        .ok_or_else(|| ApiError::invalid("body must be a JSON object with a string \"op\""))?;
    let need = module.requirement(&sub, Op::Exec, Some(&body))?;
    gw.access.authorize(&caller.user, &full, need)?;
    let reply = module.exec(&caller, &sub, body).await?;
    Ok((reply.status, Json(reply.body)).into_response())
}

/// One open watch: initial messages, then live events of its topic, until the client leaves or the right to
/// watch is revoked.
struct Session {
    gateway: Arc<Gateway>,
    caller: Caller,
    path: String,
    need: Requirement,
    source: WatchSource,
    revocations: tokio::sync::broadcast::Receiver<crate::access::Revocation>,
}

/// Drains the revocations already announced and returns the new name when one of them renamed an account that
/// covers `path`: a watch that lost its right to a rename racing it is closed `renamed`, not `grant_revoked`.
fn pending_rename(
    revocations: &mut tokio::sync::broadcast::Receiver<crate::access::Revocation>,
    path: &str,
) -> Option<String> {
    use tokio::sync::broadcast::error::TryRecvError;
    let mut found = None;
    loop {
        match revocations.try_recv() {
            Ok(r) => {
                if let Some(new_name) = r.renamed_to
                    && crate::access::covers(&r.path, path)
                {
                    found.get_or_insert(new_name);
                }
            }
            Err(TryRecvError::Lagged(_)) => {}
            Err(TryRecvError::Empty | TryRecvError::Closed) => return found,
        }
    }
}

impl Session {
    /// The watch lost its right: `renamed` (`4410`, with the new path) when a rename of its account is pending,
    /// `grant_revoked` (`4403`) otherwise.
    async fn lost(&mut self, socket: &mut WebSocket) {
        match pending_rename(&mut self.revocations, &self.path) {
            Some(new_name) => Self::renamed(socket, &new_name).await,
            None => Self::revoked(socket).await,
        }
    }

    /// `true` while the caller may still watch. Every frame is gated on this, so nothing is delivered after
    /// the grant is gone, whatever the order in which the revocation and the event were announced.
    fn allowed(&self) -> bool {
        self.gateway
            .access
            .authorize(&self.caller.user, &self.path, self.need)
            .is_ok()
    }

    async fn revoked(socket: &mut WebSocket) {
        let _ = send_json(
            socket,
            &json!({"type": "closed", "reason": "grant_revoked"}),
        )
        .await;
        close(socket, CLOSE_GRANT_REVOKED, "grant_revoked").await;
    }

    /// The account this watch is under changed its name: the final message names the new one.
    async fn renamed(socket: &mut WebSocket, new_name: &str) {
        let _ = send_json(
            socket,
            &json!({"type": "closed", "reason": "renamed", "path": new_name}),
        )
        .await;
        close(socket, CLOSE_RENAMED, "renamed").await;
    }

    async fn run(mut self, mut socket: WebSocket) {
        if !self.allowed() {
            return self.lost(&mut socket).await;
        }
        for message in std::mem::take(&mut self.source.initial) {
            if !self.allowed() {
                return self.lost(&mut socket).await;
            }
            if send_json(&mut socket, &message).await.is_err() {
                return;
            }
        }
        loop {
            // Revocations first: when both are ready, the close wins over the event.
            tokio::select! {
                biased;
                revoked = self.revocations.recv() => {
                    let relevant = match revoked {
                        Ok(r) => {
                            if let Some(new_name) = &r.renamed_to
                                && crate::access::covers(&r.path, &self.path)
                            {
                                return Self::renamed(&mut socket, new_name).await;
                            }
                            r.user.as_deref() == Some(self.caller.user.as_str())
                        }
                        Err(RecvError::Lagged(_)) => true,
                        Err(RecvError::Closed) => return,
                    };
                    // Re-check instead of trusting the path: another grant may still allow the watch.
                    if relevant && !self.allowed() {
                        return self.lost(&mut socket).await;
                    }
                }
                event = self.source.rx.recv() => match event {
                    Ok(event) => {
                        if !self.allowed() {
                            return self.lost(&mut socket).await;
                        }
                        if send_json(&mut socket, &event).await.is_err() {
                            return;
                        }
                    }
                    Err(RecvError::Lagged(_)) => {
                        close(&mut socket, 1013, "lagged").await;
                        return;
                    }
                    Err(RecvError::Closed) => return,
                },
                incoming = socket.recv() => match incoming {
                    None | Some(Err(_) | Ok(Message::Close(_))) => return,
                    Some(Ok(_)) => {}
                },
            }
        }
    }
}

async fn send_json(socket: &mut WebSocket, value: &Value) -> Result<(), axum::Error> {
    socket.send(Message::text(value.to_string())).await
}

async fn close(socket: &mut WebSocket, code: u16, reason: &'static str) {
    let _ = socket
        .send(Message::Close(Some(CloseFrame {
            code,
            reason: reason.into(),
        })))
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::AccessControl;
    use std::collections::HashMap;

    #[test]
    fn a_pending_rename_of_the_watched_path_wins_over_a_lost_right() {
        let a = AccessControl::new(HashMap::new());
        let (old, new) = ("/adapter/x/Old/demo/1", "/adapter/x/New/demo/1");
        a.set_owner(old, "alice");
        let mut rx = a.subscribe_revocations();
        a.rename(old, new, "adapter:/x/New/demo/1");
        // An unrelated revocation ahead of it does not hide it.
        a.grant(
            "/adapter/x/Other/demo/9",
            "bob",
            &[crate::access::Right::Read],
        );
        assert_eq!(
            pending_rename(&mut rx, &format!("{old}/instruments/cfd/EURUSD/quotes")).as_deref(),
            Some("adapter:/x/New/demo/1")
        );
        // Another account's rename, or nothing pending, is no rename.
        a.rename(
            "/adapter/x/Z/demo/2",
            "/adapter/x/Y/demo/2",
            "adapter:/x/Y/demo/2",
        );
        assert_eq!(pending_rename(&mut rx, &format!("{old}/orders")), None);
        assert_eq!(pending_rename(&mut rx, &format!("{old}/orders")), None);
    }
}
