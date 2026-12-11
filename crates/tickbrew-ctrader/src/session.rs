//! Reusable async cTrader Open API session (S3), read-only in this slice (S2).
//!
//! One background task owns the WebSocket. Requests are correlated by `clientMsgId`; everything
//! that is not a response goes to a broadcast channel ([`SessionEvent`]). Startup is application
//! auth, account list, demo guard, account auth, in that order; the same sequence (guard included)
//! runs again on every reconnect, followed by a re-subscription of the active spots. A request
//! whose answer never arrives resolves as [`SessionError::UnknownOutcome`] and is never resent.
//! Requests that change trading state, and the authentication requests the session owns, are
//! refused before anything is written.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use prost::Message;
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::time::{Instant, interval_at, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Message as Ws;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::credentials::Credentials;
use crate::framing::{decode_ws, encode_ws, wrap};
use crate::pb::*;
use crate::rate::RateLimiter;
use crate::url::{UrlNotAllowed, validate_url};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Reply = oneshot::Sender<Result<ProtoMessage, SessionError>>;
type P = ProtoOaPayloadType;

/// Why a request's outcome is unknown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnknownReason {
    /// No answer within the request timeout.
    Timeout,
    /// The connection was lost after the request may have been written.
    ConnectionLost,
}

/// Everything that can fail in the session. Messages never contain credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionError {
    /// The URL is not on the allow-list; nothing was connected.
    BadUrl(UrlNotAllowed),
    /// Transport failure while connecting or during the handshake.
    Connect(String),
    /// The session refused to continue (demo guard, forbidden payload type).
    Refused(String),
    /// The server answered with an error.
    Remote { code: String, description: String },
    /// The access token was invalidated or expired; the credentials file needs a new token.
    TokenInvalidated(String),
    Protocol(String),
    /// The request was not sent because the connection is down.
    Disconnected,
    /// The request may have reached the server; its outcome is unknown and it is never resent.
    UnknownOutcome { client_msg_id: String, reason: UnknownReason },
    /// The session ended (fatal error or every handle dropped).
    Closed,
}

impl std::fmt::Display for SessionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadUrl(e) => write!(f, "{e}"),
            Self::Connect(e) => write!(f, "connection failed: {e}"),
            Self::Refused(e) => write!(f, "refused: {e}"),
            Self::Remote { code, description } => write!(f, "server error {code}: {description}"),
            Self::TokenInvalidated(r) => write!(f, "the access token was invalidated or has expired ({r})"),
            Self::Protocol(e) => write!(f, "protocol error: {e}"),
            Self::Disconnected => write!(f, "not connected"),
            Self::UnknownOutcome { client_msg_id, reason } => {
                write!(f, "outcome unknown for request {client_msg_id} ({reason:?}); it was not resent")
            }
            Self::Closed => write!(f, "the session is closed"),
        }
    }
}

impl std::error::Error for SessionError {}

/// Connection state of the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnState {
    Connected,
    /// The socket is down and the session is reconnecting.
    Disconnected,
    /// The session ended and will not reconnect.
    Closed,
}

/// What the session publishes besides responses.
#[derive(Debug, Clone)]
pub enum SessionEvent {
    /// The connection is established, authenticated and the spots are re-subscribed.
    Connected,
    Disconnected,
    /// The session ended for a reason a retry cannot fix (demo guard, token, server error).
    Fatal(SessionError),
    Spot(ProtoOaSpotEvent),
    Execution(ProtoOaExecutionEvent),
    OrderError(ProtoOaOrderErrorEvent),
    TokenInvalidated(String),
    /// An error message that answers no pending request.
    Remote { code: String, description: String },
    /// Any other message (account disconnects, margin calls, ...).
    Other(ProtoMessage),
}

/// Session settings; plain data so a UI can edit them later.
#[derive(Debug, Clone)]
pub struct SessionConfig {
    pub url: String,
    pub ctid_trader_account_id: i64,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub heartbeat_interval: Duration,
    pub backoff_initial: Duration,
    pub backoff_max: Duration,
}

impl SessionConfig {
    pub fn new(url: impl Into<String>, ctid_trader_account_id: i64) -> Self {
        Self {
            url: url.into(),
            ctid_trader_account_id,
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(10),
            heartbeat_interval: Duration::from_secs(10),
            backoff_initial: Duration::from_secs(1),
            backoff_max: Duration::from_secs(30),
        }
    }
}

/// Next reconnect delay: doubled, bounded by `max`.
pub fn next_backoff(current: Duration, max: Duration) -> Duration {
    current.saturating_mul(2).min(max)
}

struct Cmd {
    id: String,
    msg: ProtoMessage,
    reply: Reply,
}

struct Shared {
    state: watch::Sender<ConnState>,
    events: broadcast::Sender<SessionEvent>,
    /// Symbols currently subscribed through the session; re-subscribed after a reconnect.
    spots: Mutex<BTreeSet<i64>>,
}

impl Shared {
    fn emit(&self, e: SessionEvent) {
        // No subscriber is not an error.
        let _ = self.events.send(e);
    }

    fn spots(&self) -> Vec<i64> {
        self.spots.lock().unwrap_or_else(std::sync::PoisonError::into_inner).iter().copied().collect()
    }
}

/// Handle to the session; cheap to clone.
#[derive(Clone)]
pub struct Session {
    cmd: mpsc::Sender<Cmd>,
    shared: Arc<Shared>,
    limiter: Arc<Mutex<RateLimiter>>,
    next_id: Arc<AtomicU64>,
    account: i64,
    request_timeout: Duration,
}

/// Payload types the session never writes on behalf of a caller: trading state changes
/// (S2) and the authentication requests the session itself owns.
const REFUSED: [P; 7] = [
    P::ProtoOaNewOrderReq,
    P::ProtoOaAmendOrderReq,
    P::ProtoOaAmendPositionSltpReq,
    P::ProtoOaCancelOrderReq,
    P::ProtoOaClosePositionReq,
    P::ProtoOaAccountAuthReq,
    P::ProtoOaApplicationAuthReq,
];

const HISTORICAL: [P; 5] = [
    P::ProtoOaDealListReq,
    P::ProtoOaGetTickdataReq,
    P::ProtoOaGetTrendbarsReq,
    P::ProtoOaOrderListByPositionIdReq,
    P::ProtoOaDealOffsetListReq,
];

fn is_token_error(code: &str) -> bool {
    code.to_ascii_uppercase().contains("TOKEN")
}

fn remote(code: String, description: Option<String>) -> SessionError {
    if is_token_error(&code) {
        SessionError::TokenInvalidated(code)
    } else {
        SessionError::Remote { code, description: description.unwrap_or_default() }
    }
}

/// Maps an error message to its error; `None` for every other message.
fn as_error(m: &ProtoMessage) -> Option<SessionError> {
    let body = m.payload.as_deref().unwrap_or_default();
    if m.payload_type == ProtoPayloadType::ErrorRes as u32 {
        return Some(match ProtoErrorRes::decode(body) {
            Ok(e) => remote(e.error_code, e.description),
            Err(e) => SessionError::Protocol(format!("undecodable error response: {e}")),
        });
    }
    if m.payload_type == P::ProtoOaErrorRes as u32 {
        return Some(match ProtoOaErrorRes::decode(body) {
            Ok(e) => remote(e.error_code, e.description),
            Err(e) => SessionError::Protocol(format!("undecodable error response: {e}")),
        });
    }
    None
}

fn decode<M: Message + Default>(m: &ProtoMessage, expect: P) -> Result<M, SessionError> {
    if m.payload_type != expect as u32 {
        return Err(SessionError::Protocol(format!("expected payload type {}, got {}", expect as u32, m.payload_type)));
    }
    M::decode(m.payload.as_deref().unwrap_or_default()).map_err(|e| SessionError::Protocol(format!("undecodable payload {}: {e}", m.payload_type)))
}

/// Publishes a message that answers no pending request.
fn dispatch(shared: &Shared, m: ProtoMessage) {
    let body = m.payload.as_deref().unwrap_or_default();
    let t = m.payload_type;
    if t == ProtoPayloadType::HeartbeatEvent as u32 {
        return;
    }
    if let Some(e) = as_error(&m) {
        match e {
            SessionError::Remote { code, description } => shared.emit(SessionEvent::Remote { code, description }),
            SessionError::TokenInvalidated(r) => shared.emit(SessionEvent::TokenInvalidated(r)),
            other => shared.emit(SessionEvent::Fatal(other)),
        }
        return;
    }
    let event = if t == P::ProtoOaSpotEvent as u32 {
        ProtoOaSpotEvent::decode(body).ok().map(SessionEvent::Spot)
    } else if t == P::ProtoOaExecutionEvent as u32 {
        ProtoOaExecutionEvent::decode(body).ok().map(SessionEvent::Execution)
    } else if t == P::ProtoOaOrderErrorEvent as u32 {
        ProtoOaOrderErrorEvent::decode(body).ok().map(SessionEvent::OrderError)
    } else if t == P::ProtoOaAccountsTokenInvalidatedEvent as u32 {
        let reason = ProtoOaAccountsTokenInvalidatedEvent::decode(body).ok().and_then(|e| e.reason);
        Some(SessionEvent::TokenInvalidated(reason.unwrap_or_else(|| "token invalidated".into())))
    } else {
        Some(SessionEvent::Other(m.clone()))
    };
    if let Some(e) = event {
        shared.emit(e);
    }
}

async fn send(ws: &mut Socket, m: &ProtoMessage) -> Result<(), SessionError> {
    ws.send(Ws::Binary(encode_ws(m).into())).await.map_err(|_| SessionError::Connect("connection closed".into()))
}

/// Sends one handshake request and waits for its answer; other messages are published.
async fn exchange<M: Message>(ws: &mut Socket, shared: &Shared, cfg: &SessionConfig, ptype: P, req: &M, expect: P) -> Result<ProtoMessage, SessionError> {
    let id = format!("tb-hs-{}", ptype as u32);
    send(ws, &wrap(ptype as u32, req, Some(id.clone()))).await?;
    let deadline = Instant::now() + cfg.request_timeout;
    loop {
        let next = tokio::select! {
            () = sleep_until(deadline) => return Err(SessionError::Connect("handshake timed out".into())),
            next = ws.next() => next,
        };
        let m = match next {
            Some(Ok(Ws::Binary(b))) => decode_ws(&b).map_err(|e| SessionError::Protocol(e.to_string()))?,
            Some(Ok(Ws::Close(_))) | None | Some(Err(_)) => return Err(SessionError::Connect("connection closed during the handshake".into())),
            Some(Ok(_)) => continue,
        };
        if m.client_msg_id.as_deref() == Some(id.as_str()) {
            if let Some(e) = as_error(&m) {
                return Err(e);
            }
            if m.payload_type != expect as u32 {
                return Err(SessionError::Protocol(format!("expected payload type {}, got {}", expect as u32, m.payload_type)));
            }
            return Ok(m);
        }
        dispatch(shared, m);
    }
}

/// Connects and runs the startup sequence, then re-subscribes the active spots.
async fn establish(cfg: &SessionConfig, creds: &Credentials, shared: &Shared) -> Result<Socket, SessionError> {
    // A second install fails harmlessly: some provider is already in place.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let _ = provider.install_default();
    let (mut ws, _) = timeout(cfg.connect_timeout, connect_async(cfg.url.as_str()))
        .await
        .map_err(|_| SessionError::Connect("timed out".into()))?
        .map_err(|e| SessionError::Connect(e.to_string()))?;

    let app = ProtoOaApplicationAuthReq {
        client_id: creds.client_id.expose().into(),
        client_secret: creds.client_secret.expose().into(),
        ..Default::default()
    };
    exchange(&mut ws, shared, cfg, P::ProtoOaApplicationAuthReq, &app, P::ProtoOaApplicationAuthRes).await?;

    let list = ProtoOaGetAccountListByAccessTokenReq { access_token: creds.access_token.expose().into(), ..Default::default() };
    let res = exchange(&mut ws, shared, cfg, P::ProtoOaGetAccountsByAccessTokenReq, &list, P::ProtoOaGetAccountsByAccessTokenRes).await?;
    let list: ProtoOaGetAccountListByAccessTokenRes = decode(&res, P::ProtoOaGetAccountsByAccessTokenRes)?;

    // Demo guard (S2): the configured account must be listed and every entry for it must be
    // explicitly demo. A missing `isLive` counts as live. Nothing is authenticated before this.
    let ours: Vec<_> = list.ctid_trader_account.iter().filter(|a| i64::try_from(a.ctid_trader_account_id) == Ok(cfg.ctid_trader_account_id)).collect();
    if ours.is_empty() || ours.iter().any(|a| a.is_live != Some(false)) {
        return Err(SessionError::Refused(format!(
            "account {} is live, not reported as demo, or not in the token's account list",
            cfg.ctid_trader_account_id
        )));
    }

    let auth = ProtoOaAccountAuthReq {
        ctid_trader_account_id: cfg.ctid_trader_account_id,
        access_token: creds.access_token.expose().into(),
        ..Default::default()
    };
    exchange(&mut ws, shared, cfg, P::ProtoOaAccountAuthReq, &auth, P::ProtoOaAccountAuthRes).await?;

    let spots = shared.spots();
    if !spots.is_empty() {
        let sub = ProtoOaSubscribeSpotsReq { ctid_trader_account_id: cfg.ctid_trader_account_id, symbol_id: spots, ..Default::default() };
        exchange(&mut ws, shared, cfg, P::ProtoOaSubscribeSpotsReq, &sub, P::ProtoOaSubscribeSpotsRes).await?;
    }
    Ok(ws)
}

enum End {
    Lost,
    Dropped,
}

fn fail_pending(pending: &mut HashMap<String, Reply>) {
    for (id, reply) in pending.drain() {
        let _ = reply.send(Err(SessionError::UnknownOutcome { client_msg_id: id, reason: UnknownReason::ConnectionLost }));
    }
}

/// Serves one connection until it is lost or every handle is dropped.
async fn serve(ws: &mut Socket, rx: &mut mpsc::Receiver<Cmd>, pending: &mut HashMap<String, Reply>, shared: &Shared, heartbeat: Duration) -> End {
    let mut tick = interval_at(Instant::now() + heartbeat, heartbeat);
    loop {
        tokio::select! {
            cmd = rx.recv() => {
                let Some(Cmd { id, msg, reply }) = cmd else { return End::Dropped };
                pending.insert(id, reply);
                if send(ws, &msg).await.is_err() {
                    return End::Lost;
                }
            }
            _ = tick.tick() => {
                // Callers that timed out dropped their receiver; forget their entries.
                pending.retain(|_, r| !r.is_closed());
                let hb = wrap(ProtoPayloadType::HeartbeatEvent as u32, &ProtoHeartbeatEvent::default(), None);
                if send(ws, &hb).await.is_err() {
                    return End::Lost;
                }
            }
            frame = ws.next() => match frame {
                Some(Ok(Ws::Binary(b))) => {
                    let Ok(m) = decode_ws(&b) else { return End::Lost };
                    let waiting = m.client_msg_id.as_ref().and_then(|id| pending.remove(id));
                    match waiting {
                        Some(reply) => {
                            let _ = reply.send(as_error(&m).map_or(Ok(m), Err));
                        }
                        None => dispatch(shared, m),
                    }
                }
                Some(Ok(Ws::Close(_)) | Err(_)) | None => return End::Lost,
                Some(Ok(_)) => {}
            },
        }
    }
}

fn is_transient(e: &SessionError) -> bool {
    matches!(e, SessionError::Connect(_))
}

/// Ends the session: no further connection attempts, queued requests answer `Closed`.
fn close(shared: &Shared, rx: &mut mpsc::Receiver<Cmd>, pending: &mut HashMap<String, Reply>, fatal: Option<SessionError>) {
    shared.state.send_replace(ConnState::Closed);
    fail_pending(pending);
    rx.close();
    while let Ok(c) = rx.try_recv() {
        let _ = c.reply.send(Err(SessionError::Closed));
    }
    if let Some(e) = fatal {
        shared.emit(SessionEvent::Fatal(e));
    }
}

async fn run(mut ws: Socket, cfg: SessionConfig, creds: Credentials, shared: Arc<Shared>, mut rx: mpsc::Receiver<Cmd>) {
    let mut pending: HashMap<String, Reply> = HashMap::new();
    loop {
        if matches!(serve(&mut ws, &mut rx, &mut pending, &shared, cfg.heartbeat_interval).await, End::Dropped) {
            close(&shared, &mut rx, &mut pending, None);
            return;
        }
        shared.state.send_replace(ConnState::Disconnected);
        fail_pending(&mut pending);
        shared.emit(SessionEvent::Disconnected);

        let mut backoff = cfg.backoff_initial;
        ws = loop {
            let wake = Instant::now() + backoff;
            // Requests that arrive while the socket is down are refused, not queued.
            loop {
                tokio::select! {
                    () = sleep_until(wake) => break,
                    cmd = rx.recv() => match cmd {
                        Some(c) => {
                            let _ = c.reply.send(Err(SessionError::Disconnected));
                        }
                        None => {
                            close(&shared, &mut rx, &mut pending, None);
                            return;
                        }
                    },
                }
            }
            match establish(&cfg, &creds, &shared).await {
                Ok(s) => break s,
                Err(e) if is_transient(&e) => backoff = next_backoff(backoff, cfg.backoff_max),
                Err(e) => {
                    close(&shared, &mut rx, &mut pending, Some(e));
                    return;
                }
            }
        };
        shared.state.send_replace(ConnState::Connected);
        shared.emit(SessionEvent::Connected);
    }
}

impl Session {
    /// Validates the URL, connects and runs the startup sequence once; a failure is returned to
    /// the caller. After that the background task owns reconnection.
    pub async fn connect(cfg: SessionConfig, creds: Credentials) -> Result<Session, SessionError> {
        validate_url(&cfg.url).map_err(SessionError::BadUrl)?;
        let (state, _) = watch::channel(ConnState::Disconnected);
        let (events, _) = broadcast::channel(1024);
        let shared = Arc::new(Shared { state, events, spots: Mutex::new(BTreeSet::new()) });
        let ws = establish(&cfg, &creds, &shared).await?;
        shared.state.send_replace(ConnState::Connected);
        shared.emit(SessionEvent::Connected);
        let (cmd, rx) = mpsc::channel(256);
        let session = Session {
            cmd,
            shared: shared.clone(),
            limiter: Arc::new(Mutex::new(RateLimiter::default())),
            next_id: Arc::new(AtomicU64::new(1)),
            account: cfg.ctid_trader_account_id,
            request_timeout: cfg.request_timeout,
        };
        tokio::spawn(run(ws, cfg, creds, shared, rx));
        Ok(session)
    }

    pub fn state(&self) -> ConnState {
        *self.shared.state.borrow()
    }

    /// Venue events and connection changes from now on.
    pub fn subscribe_events(&self) -> broadcast::Receiver<SessionEvent> {
        self.shared.events.subscribe()
    }

    /// Sends one request and waits for its answer. Trading-state requests and the
    /// authentication requests are refused before anything is written. A request that gets no
    /// answer resolves as [`SessionError::UnknownOutcome`] and is never resent.
    pub async fn request<M: Message>(&self, payload_type: u32, msg: &M) -> Result<ProtoMessage, SessionError> {
        if REFUSED.iter().any(|&t| t as u32 == payload_type) {
            return Err(SessionError::Refused(format!("payload type {payload_type} is not available through this session")));
        }
        match self.state() {
            ConnState::Closed => return Err(SessionError::Closed),
            ConnState::Disconnected => return Err(SessionError::Disconnected),
            ConnState::Connected => {}
        }
        let historical = HISTORICAL.iter().any(|&t| t as u32 == payload_type);
        let at = self.limiter.lock().unwrap_or_else(std::sync::PoisonError::into_inner).schedule(Instant::now(), historical);
        sleep_until(at).await;

        let id = format!("tb-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        let (reply, answer) = oneshot::channel();
        let cmd = Cmd { id: id.clone(), msg: wrap(payload_type, msg, Some(id.clone())), reply };
        self.cmd.send(cmd).await.map_err(|_| SessionError::Closed)?;
        let unknown = |reason| SessionError::UnknownOutcome { client_msg_id: id.clone(), reason };
        match timeout(self.request_timeout, answer).await {
            Err(_) => Err(unknown(UnknownReason::Timeout)),
            Ok(Err(_)) => Err(unknown(UnknownReason::ConnectionLost)),
            Ok(Ok(r)) => r,
        }
    }

    async fn call<M: Message, R: Message + Default>(&self, req: P, msg: &M, res: P) -> Result<R, SessionError> {
        decode(&self.request(req as u32, msg).await?, res)
    }

    pub async fn symbols_list(&self) -> Result<ProtoOaSymbolsListRes, SessionError> {
        let req = ProtoOaSymbolsListReq { ctid_trader_account_id: self.account, ..Default::default() };
        self.call(P::ProtoOaSymbolsListReq, &req, P::ProtoOaSymbolsListRes).await
    }

    pub async fn symbol_by_id(&self, ids: Vec<i64>) -> Result<ProtoOaSymbolByIdRes, SessionError> {
        let req = ProtoOaSymbolByIdReq { ctid_trader_account_id: self.account, symbol_id: ids, ..Default::default() };
        self.call(P::ProtoOaSymbolByIdReq, &req, P::ProtoOaSymbolByIdRes).await
    }

    /// Subscribes to spots; the symbols are re-subscribed after every reconnect.
    pub async fn subscribe_spots(&self, ids: Vec<i64>) -> Result<ProtoOaSubscribeSpotsRes, SessionError> {
        let req = ProtoOaSubscribeSpotsReq { ctid_trader_account_id: self.account, symbol_id: ids.clone(), ..Default::default() };
        let res = self.call(P::ProtoOaSubscribeSpotsReq, &req, P::ProtoOaSubscribeSpotsRes).await?;
        self.shared.spots.lock().unwrap_or_else(std::sync::PoisonError::into_inner).extend(ids);
        Ok(res)
    }

    pub async fn unsubscribe_spots(&self, ids: Vec<i64>) -> Result<ProtoOaUnsubscribeSpotsRes, SessionError> {
        let req = ProtoOaUnsubscribeSpotsReq { ctid_trader_account_id: self.account, symbol_id: ids.clone(), ..Default::default() };
        let res = self.call(P::ProtoOaUnsubscribeSpotsReq, &req, P::ProtoOaUnsubscribeSpotsRes).await?;
        let mut spots = self.shared.spots.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for id in ids {
            spots.remove(&id);
        }
        Ok(res)
    }

    pub async fn trader(&self) -> Result<ProtoOaTraderRes, SessionError> {
        let req = ProtoOaTraderReq { ctid_trader_account_id: self.account, ..Default::default() };
        self.call(P::ProtoOaTraderReq, &req, P::ProtoOaTraderRes).await
    }

    pub async fn reconcile(&self) -> Result<ProtoOaReconcileRes, SessionError> {
        let req = ProtoOaReconcileReq { ctid_trader_account_id: self.account, ..Default::default() };
        self.call(P::ProtoOaReconcileReq, &req, P::ProtoOaReconcileRes).await
    }

    pub async fn deal_list(&self, from_ms: i64, to_ms: i64, max_rows: Option<i32>) -> Result<ProtoOaDealListRes, SessionError> {
        let req = ProtoOaDealListReq {
            ctid_trader_account_id: self.account,
            from_timestamp: Some(from_ms),
            to_timestamp: Some(to_ms),
            max_rows,
            ..Default::default()
        };
        self.call(P::ProtoOaDealListReq, &req, P::ProtoOaDealListRes).await
    }
}
