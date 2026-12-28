//! HTTP and WebSocket surface: authentication, central authorization, then dispatch to a module.

use std::{path::PathBuf, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, FromRequest, Request, State,
        ws::rejection::WebSocketUpgradeRejection,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, Uri, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use tokio::{sync::broadcast::error::RecvError, time::MissedTickBehavior};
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
            // Authorization is decided above; only now is the query of the watch looked at.
            let source = module
                .watch_with_query(&caller, &sub, uri.query().unwrap_or_default())
                .await?;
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

async fn ns_post(State(gw): State<Arc<Gateway>>, request: Request) -> Result<Response, ApiError> {
    let caller = gw.authenticate(request.headers(), request.uri(), false)?;
    let (module, sub, full) = gw.route(request.uri())?;
    // A module may demand a right before the body is read or parsed, so an unauthorized caller gets 403
    // regardless of the body and cannot tell unknown ids apart.
    if let Some(pre) = module.exec_precheck(&sub) {
        gw.access.authorize(&caller.user, &full, pre)?;
    }
    let body = match Bytes::from_request(request, &gw).await {
        Ok(body) => body,
        Err(error) if module.exec_body_rejection_is_invalid(&sub) => {
            return Err(ApiError::invalid(error.to_string()));
        }
        Err(error) => return Ok(error.into_response()),
    };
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

/// What a closed watch is told.
#[derive(Debug, PartialEq, Eq)]
enum Closing {
    /// The account was renamed and the caller holds the right on it under its new name.
    Renamed(String),
    /// The right is gone (`grant_revoked`), with no hint of any new name.
    Revoked,
}

/// One rename that covers `path`: the account's new canonical name and the access path the same watch has under
/// it.
fn rename_step(r: &crate::access::Revocation, path: &str) -> Option<(String, String)> {
    let new_name = r.renamed_to.as_ref()?;
    if !crate::access::covers(&r.path, path) {
        return None;
    }
    let account = new_name.strip_prefix("adapter:/")?;
    Some((
        new_name.clone(),
        format!("/adapter/{account}{}", &path[r.path.len()..]),
    ))
}

/// Drains the revocations already announced, following the renames of the watched account (a chain of renames
/// ends at the last name), starting from `current` (the rename already received, if any).
fn drain_renames(
    revocations: &mut tokio::sync::broadcast::Receiver<crate::access::Revocation>,
    path: &str,
    mut current: Option<(String, String)>,
) -> Option<(String, String)> {
    use tokio::sync::broadcast::error::TryRecvError;
    loop {
        match revocations.try_recv() {
            Ok(r) => {
                let at = current.as_ref().map_or(path, |(_, p)| p.as_str());
                if let Some(step) = rename_step(&r, at) {
                    current = Some(step);
                }
            }
            Err(TryRecvError::Lagged(_)) => {}
            Err(TryRecvError::Empty | TryRecvError::Closed) => return current,
        }
    }
}

/// The final message of a watch that lost its right: a rename is announced only to a caller who holds `need` on
/// the account under its new name, so a revoked grantee never learns it.
fn closing(
    access: &crate::access::AccessControl,
    user: &str,
    need: Requirement,
    renamed: Option<(String, String)>,
) -> Closing {
    match renamed {
        Some((name, path)) if access.authorize(user, &path, need).is_ok() => Closing::Renamed(name),
        _ => Closing::Revoked,
    }
}

impl Session {
    /// The watch lost its right: `renamed` (`4410`, with the new path) when a rename of its account is pending,
    /// `grant_revoked` (`4403`) otherwise.
    async fn lost(&mut self, socket: &mut WebSocket) {
        let renamed = drain_renames(&mut self.revocations, &self.path, None);
        self.close_with(socket, renamed).await
    }

    async fn close_with(&self, socket: &mut WebSocket, renamed: Option<(String, String)>) {
        let access = &self.gateway.access;
        match closing(access, &self.caller.user, self.need, renamed) {
            Closing::Renamed(name) => Self::renamed(socket, &name).await,
            Closing::Revoked => Self::revoked(socket).await,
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
        let conflate = self.source.conflate_ms.map(Duration::from_millis);
        for mut message in std::mem::take(&mut self.source.initial) {
            if !self.allowed() {
                return self.lost(&mut socket).await;
            }
            // Every message of a conflated watch says how many ticks it stands for.
            if conflate.is_some() {
                message["conflated"] = json!(1);
            }
            if send_json(&mut socket, &message).await.is_err() {
                return;
            }
        }
        // Conflation: the latest event of the interval and the number of events it stands for. A conflated
        // watcher never lags: it keeps only the latest and counts what the broadcast dropped.
        let mut latest: Option<Arc<Value>> = None;
        let mut folded = 0u64;
        let mut timer = conflate.map(|every| {
            let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
            timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
            timer
        });
        loop {
            // Order matters under a sustained burst: revocations, then the sampler's timer and the client's
            // frames, and only then the event stream, so a ready event stream never starves them.
            tokio::select! {
                biased;
                revoked = self.revocations.recv() => {
                    let relevant = match revoked {
                        Ok(r) => {
                            if let Some(step) = rename_step(&r, &self.path) {
                                let renamed =
                                    drain_renames(&mut self.revocations, &self.path, Some(step));
                                return self.close_with(&mut socket, renamed).await;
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
                () = tick(&mut timer) => {
                    if let Some(event) = latest.take() {
                        if !self.allowed() {
                            return self.lost(&mut socket).await;
                        }
                        let mut message = (*event).clone();
                        message["conflated"] = json!(std::mem::take(&mut folded));
                        if send_json(&mut socket, &message).await.is_err() {
                            return;
                        }
                    }
                },
                incoming = socket.recv() => match incoming {
                    None | Some(Err(_) | Ok(Message::Close(_))) => return,
                    Some(Ok(_)) => {}
                },
                event = self.source.rx.recv() => match event {
                    Ok(event) => {
                        if !self.allowed() {
                            return self.lost(&mut socket).await;
                        }
                        if conflate.is_some() {
                            latest = Some(event);
                            folded += 1;
                        } else if send_json(&mut socket, &event).await.is_err() {
                            return;
                        }
                    }
                    // A conflated watch loses nothing it promised: the dropped events are folded into the count.
                    Err(RecvError::Lagged(missed)) if conflate.is_some() => {
                        // Take what is already buffered so the next tick is not empty. A quote that
                        // predates the gap is never kept: `latest` is only ever a newer event.
                        let (newest, count) = drain_after_lag(&mut self.source.rx, missed);
                        latest = newest;
                        folded += count;
                    }
                    Err(RecvError::Lagged(_)) => {
                        close(&mut socket, 1013, "lagged").await;
                        return;
                    }
                    Err(RecvError::Closed) => return,
                },
            }
        }
    }
}

/// Upper bound on events taken after a lag: the hub's channel capacity.
const DRAIN_LIMIT: usize = 256;

/// After a `Lagged(missed)` on a conflated watch: takes the events already buffered, without waiting and
/// at most `DRAIN_LIMIT` of them. Returns the newest one (if any) and the count to fold: `missed` plus
/// every drained event. Nothing is sent from here.
fn drain_after_lag(
    rx: &mut tokio::sync::broadcast::Receiver<Arc<Value>>,
    missed: u64,
) -> (Option<Arc<Value>>, u64) {
    use tokio::sync::broadcast::error::TryRecvError;
    let mut latest = None;
    let mut folded = missed;
    for _ in 0..DRAIN_LIMIT {
        match rx.try_recv() {
            Ok(event) => {
                latest = Some(event);
                folded += 1;
            }
            // A further lag: those events are gone, and so is any quote older than them.
            Err(TryRecvError::Lagged(n)) => {
                latest = None;
                folded += n;
            }
            // Closed: keep what was drained; the next `recv` observes the close.
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
        }
    }
    (latest, folded)
}

/// Waits for the next conflation interval; never ready for a raw watch.
async fn tick(timer: &mut Option<tokio::time::Interval>) {
    match timer {
        Some(timer) => {
            timer.tick().await;
        }
        None => std::future::pending().await,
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

    fn ev(n: u64) -> Arc<Value> {
        Arc::new(json!({ "n": n }))
    }

    #[test]
    fn a_lag_keeps_the_newest_buffered_event_and_folds_missed_plus_drained() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(2);
        for n in 1..=5 {
            tx.send(ev(n)).unwrap();
        }
        let Err(tokio::sync::broadcast::error::TryRecvError::Lagged(missed)) = rx.try_recv() else {
            panic!("expected a lag");
        };
        assert_eq!(missed, 3);
        let (latest, folded) = drain_after_lag(&mut rx, missed);
        assert_eq!(latest.unwrap()["n"], 5);
        assert_eq!(folded, 5);
        assert!(rx.try_recv().is_err(), "the channel is drained");
    }

    #[test]
    fn a_lag_with_nothing_buffered_leaves_no_latest_and_folds_only_missed() {
        let (_tx, mut rx) = tokio::sync::broadcast::channel::<Arc<Value>>(2);
        let (latest, folded) = drain_after_lag(&mut rx, 7);
        assert!(latest.is_none());
        assert_eq!(folded, 7);
    }

    #[test]
    fn a_drain_keeps_what_it_took_when_the_channel_closes() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(4);
        tx.send(ev(1)).unwrap();
        tx.send(ev(2)).unwrap();
        drop(tx);
        let (latest, folded) = drain_after_lag(&mut rx, 1);
        assert_eq!(latest.unwrap()["n"], 2);
        assert_eq!(folded, 3);
    }

    #[test]
    fn a_drain_stops_at_its_limit_and_leaves_the_rest_buffered() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(DRAIN_LIMIT + 10);
        for n in 0..(DRAIN_LIMIT as u64 + 5) {
            tx.send(ev(n)).unwrap();
        }
        let (latest, folded) = drain_after_lag(&mut rx, 0);
        assert_eq!(folded, DRAIN_LIMIT as u64);
        assert_eq!(latest.unwrap()["n"], DRAIN_LIMIT as u64 - 1);
        assert_eq!(rx.try_recv().unwrap()["n"], DRAIN_LIMIT as u64);
    }

    fn pending(
        rx: &mut tokio::sync::broadcast::Receiver<crate::access::Revocation>,
        path: &str,
    ) -> Option<String> {
        drain_renames(rx, path, None).map(|(name, _)| name)
    }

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
            pending(&mut rx, &format!("{old}/instruments/cfd/EURUSD/quotes")).as_deref(),
            Some("adapter:/x/New/demo/1")
        );
        // Another account's rename, or nothing pending, is no rename.
        a.rename(
            "/adapter/x/Z/demo/2",
            "/adapter/x/Y/demo/2",
            "adapter:/x/Y/demo/2",
        );
        assert_eq!(pending(&mut rx, &format!("{old}/orders")), None);
        assert_eq!(pending(&mut rx, &format!("{old}/orders")), None);
    }

    #[test]
    fn a_chain_of_renames_ends_at_the_last_name_and_path() {
        let a = AccessControl::new(HashMap::new());
        let (one, two, three) = ("/adapter/x/A/1", "/adapter/x/B/1", "/adapter/x/C/1");
        a.set_owner(one, "alice");
        let mut rx = a.subscribe_revocations();
        a.rename(one, two, "adapter:/x/B/1");
        a.rename(two, three, "adapter:/x/C/1");
        assert_eq!(
            drain_renames(&mut rx, &format!("{one}/orders"), None),
            Some(("adapter:/x/C/1".to_owned(), format!("{three}/orders")))
        );
    }

    #[test]
    fn a_revoked_watcher_is_not_told_the_new_name_but_a_kept_right_is() {
        let a = AccessControl::new(HashMap::new());
        let (old, new) = ("/adapter/x/Old/demo/1", "/adapter/x/New/demo/1");
        let need = Requirement::Right(crate::access::Right::Read);
        let watched = format!("{old}/instruments/cfd/EURUSD/quotes");
        a.set_owner(old, "alice");
        a.grant(old, "bob", &[crate::access::Right::Read]);
        a.grant(old, "carol", &[crate::access::Right::Read]);
        let mut bob = a.subscribe_revocations();
        let mut carol = a.subscribe_revocations();
        // Bob is revoked, then the account is renamed before his watch drained its revocations.
        a.revoke(old, "bob");
        a.rename(old, new, "adapter:/x/New/demo/1");
        let found = drain_renames(&mut bob, &watched, None);
        assert_eq!(closing(&a, "bob", need, found), Closing::Revoked);
        // Carol keeps her grant (it moved with the account): she is told the new name.
        let found = drain_renames(&mut carol, &watched, None);
        assert_eq!(
            closing(&a, "carol", need, found),
            Closing::Renamed("adapter:/x/New/demo/1".to_owned())
        );
    }
}
