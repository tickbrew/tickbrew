//! Reusable async cTrader Open API session (S3): reads, plus the minimal demo-only order path (S2, S13).
//!
//! One background task owns the WebSocket. Requests are correlated by `clientMsgId`; everything
//! that is not a response goes to a broadcast channel ([`SessionEvent`]). Startup is application
//! auth, account list, demo guard, account auth, in that order; the same sequence (guard included)
//! runs again on every reconnect, followed by a re-subscription of the active spots. A request
//! whose answer never arrives resolves as [`SessionError::UnknownOutcome`] and is never resent.
//! Requests that change trading state, except the order requests of the minimal order path (new, amend and cancel
//! order, close of a position), and the authentication requests the session owns, are refused before anything is
//! written.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use futures_util::{FutureExt, SinkExt, StreamExt};
use prost::Message;
use tokio::io::{AsyncRead, AsyncWrite};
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
    Remote {
        code: String,
        description: String,
    },
    /// The access token was invalidated or expired; the credentials file needs a new token.
    TokenInvalidated(String),
    Protocol(String),
    /// The request was not sent because the connection is down.
    Disconnected,
    /// The request may have reached the server; its outcome is unknown and it is never resent.
    UnknownOutcome {
        client_msg_id: String,
        reason: UnknownReason,
    },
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
            Self::TokenInvalidated(r) => {
                write!(f, "the access token was invalidated or has expired ({r})")
            }
            Self::Protocol(e) => write!(f, "protocol error: {e}"),
            Self::Disconnected => write!(f, "not connected"),
            Self::UnknownOutcome {
                client_msg_id,
                reason,
            } => {
                write!(
                    f,
                    "outcome unknown for request {client_msg_id} ({reason:?}); it was not resent"
                )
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

/// What the spot feed of [`Session::subscribe_spot_feed`] carries: every spot the venue sent, in order, with the
/// connection changes in their place among them.
#[derive(Debug, Clone)]
pub enum SpotFeed {
    Spot(ProtoOaSpotEvent),
    /// The connection is established and the spots are re-subscribed (as [`SessionEvent::Connected`]).
    Connected,
    /// The connection dropped (as [`SessionEvent::Disconnected`]): spots before it are all delivered ahead of it.
    Disconnected,
}

/// What the session publishes besides responses. Spots are not here: a burst of them must not push other events
/// out of this bounded channel, and they must never be lost (see [`SpotFeed`]).
#[derive(Debug, Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "constructed and matched outside this crate; boxing the execution event would ripple there"
)]
pub enum SessionEvent {
    /// The connection is established, authenticated and the spots are re-subscribed.
    Connected,
    Disconnected,
    /// The session ended for a reason a retry cannot fix (demo guard, token, server error).
    Fatal(SessionError),
    Execution(ProtoOaExecutionEvent),
    OrderError(ProtoOaOrderErrorEvent),
    TokenInvalidated(String),
    /// An error message that answers no pending request.
    Remote {
        code: String,
        description: String,
    },
    /// Any other message (account disconnects, margin calls, ...).
    Other(Unclassified),
}

/// A message the session does not classify. Its `Debug` output shows only the type, never the
/// payload, so an unexpected message cannot leak a token into logs.
#[derive(Clone)]
pub struct Unclassified(pub ProtoMessage);

impl std::fmt::Debug for Unclassified {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Unclassified(payloadType {})", self.0.payload_type)
    }
}

/// Session settings; plain data so a UI can edit them later.
#[derive(Debug, Clone)]
pub struct SessionConfig {
    pub url: String,
    pub ctid_trader_account_id: i64,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub heartbeat_interval: Duration,
    /// Maximum time without any received frame before the connection is lost.
    pub silence_timeout: Duration,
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
            silence_timeout: Duration::from_secs(30),
            backoff_initial: Duration::from_secs(1),
            backoff_max: Duration::from_secs(30),
        }
    }
}

/// Next reconnect delay: doubled, bounded by `max`.
pub fn next_backoff(current: Duration, max: Duration) -> Duration {
    current
        .saturating_mul(2)
        .max(MIN_BACKOFF)
        .min(max.max(MIN_BACKOFF))
}

const MIN_BACKOFF: Duration = Duration::from_millis(1);

/// What a confirmed answer changes in the session's own state.
enum Effect {
    None,
    /// `single`: the request named one symbol, so `ALREADY_SUBSCRIBED` is the state wanted (a release that
    /// overtakes the request strips its symbols from `ids`, `single` stays what was sent).
    Subscribe {
        ids: Vec<i64>,
        single: bool,
    },
    Unsubscribe(Vec<i64>),
    /// Release spots: the record drops them the moment the command is handled, in every connection
    /// state; the unsubscribe is written only when the socket is serving.
    Release(Vec<i64>),
}

struct Cmd {
    id: String,
    msg: ProtoMessage,
    reply: Reply,
    effect: Effect,
}

struct Pending {
    reply: Reply,
    effect: Effect,
}

/// Symbols subscribed through the session. Owned by the background task and changed only when a
/// subscribe or unsubscribe answer arrives, so a reconnect never races a caller.
type Spots = BTreeSet<i64>;

struct Shared {
    state: watch::Sender<ConnState>,
    events: broadcast::Sender<SessionEvent>,
    /// The spot feeds: unbounded and ordered, so a spot is never dropped between the venue and its reader. A
    /// reader that stops reading makes the queue grow; one whose receiver is gone is removed on the next send.
    feeds: Mutex<Vec<mpsc::UnboundedSender<SpotFeed>>>,
    /// The account-list entry of the configured account, as the venue reported it after the last
    /// handshake (broker name and trader login for the account's name).
    entry: Mutex<Option<ProtoOaCtidTraderAccount>>,
    #[cfg(feature = "fault-switches")]
    fault: Arc<crate::fault::Faults>,
}

impl Shared {
    fn apply(&self, spots: &mut Spots, effect: Effect) {
        match effect {
            Effect::None => {}
            Effect::Subscribe { ids, .. } => {
                #[cfg(feature = "fault-switches")]
                self.fault.uncut(&ids);
                spots.extend(ids);
            }
            Effect::Unsubscribe(ids) => {
                for id in ids {
                    spots.remove(&id);
                }
            }
            // Already applied when the command was handled; applying it again at the answer could
            // remove a symbol subscribed again in between.
            Effect::Release(_) => {}
        }
    }

    async fn fault_notification(&self) {
        #[cfg(feature = "fault-switches")]
        self.fault.notified().await;
        #[cfg(not(feature = "fault-switches"))]
        std::future::pending::<()>().await;
    }

    #[cfg(feature = "fault-switches")]
    fn handshake_faults(&self, spots: &Spots) -> Result<(), SessionError> {
        while let Some(event) = self.fault.pop() {
            match event {
                crate::fault::Event::DataToggle => {
                    // The handshake will reconcile its subscriptions before reporting connected.
                    let _ = self.fault.toggle_data_now(spots);
                }
                crate::fault::Event::LinkCut => {
                    self.fault.link_cut_now(spots);
                    return Err(SessionError::Connect("fault link cut".into()));
                }
            }
        }
        Ok(())
    }

    fn emit(&self, e: SessionEvent) {
        // The feed sees the connection change at the same point in its sequence as the broadcast does.
        match e {
            SessionEvent::Connected => self.feed(&SpotFeed::Connected),
            SessionEvent::Disconnected => self.feed(&SpotFeed::Disconnected),
            _ => {}
        }
        // No subscriber is not an error.
        let _ = self.events.send(e);
    }

    fn feed(&self, item: &SpotFeed) {
        self.feeds
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|tx| tx.send(item.clone()).is_ok());
    }
}

/// Handle to the session; cheap to clone.
#[derive(Clone)]
pub struct Session {
    cmd: mpsc::Sender<Cmd>,
    shared: Arc<Shared>,
    limiter: Arc<Mutex<RateLimiter>>,
    next_id: Arc<AtomicU64>,
    /// The caller-chosen `clientMsgId`s of [`Session::request_with_id`] requests that are pending, or whose
    /// outcome is unknown: such an id is never reused, so a request is never resent under it.
    reserved_ids: Arc<Mutex<HashSet<String>>>,
    account: i64,
    request_timeout: Duration,
}

/// A caller-chosen `clientMsgId` held by a request. It is released when the request ends with a known outcome. Once
/// the request was handed to the connection task `keep` is set, so an outcome that stays unknown (the venue may
/// still act on it: a timeout, a lost connection, a dropped future) keeps the id reserved for the session's lifetime.
struct IdReservation {
    ids: Arc<Mutex<HashSet<String>>>,
    id: String,
    keep: bool,
}

impl Drop for IdReservation {
    fn drop(&mut self) {
        if !self.keep {
            self.ids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&self.id);
        }
    }
}

/// The only payload types the generic request API accepts: read-only requests the data and
/// reconciliation clients need, plus the order requests of the minimal order path (new, amend and cancel
/// order, and the close of a position; the answers are an execution event or an order error). Everything else
/// (other trading state such as amending a position's stop loss, token, logout, margin call updates, the
/// authentication requests the session owns) is refused before anything is written.
const ALLOWED: [P; 24] = [
    P::ProtoOaVersionReq,
    P::ProtoOaSymbolsListReq,
    P::ProtoOaSymbolByIdReq,
    P::ProtoOaAssetListReq,
    P::ProtoOaAssetClassListReq,
    P::ProtoOaSymbolCategoryReq,
    P::ProtoOaSubscribeSpotsReq,
    P::ProtoOaUnsubscribeSpotsReq,
    P::ProtoOaTraderReq,
    P::ProtoOaReconcileReq,
    P::ProtoOaOrderListReq,
    P::ProtoOaOrderDetailsReq,
    P::ProtoOaOrderListByPositionIdReq,
    P::ProtoOaDealListReq,
    P::ProtoOaDealListByPositionIdReq,
    P::ProtoOaDealOffsetListReq,
    P::ProtoOaCashFlowHistoryListReq,
    P::ProtoOaGetTrendbarsReq,
    P::ProtoOaGetTickdataReq,
    P::ProtoOaGetPositionUnrealizedPnlReq,
    // The minimal order path (phase 1, demo only): nothing else that changes trading state.
    P::ProtoOaNewOrderReq,
    P::ProtoOaAmendOrderReq,
    P::ProtoOaCancelOrderReq,
    // Closing a position TickBrew opened (S13): a reduce-only market order tied to the position.
    P::ProtoOaClosePositionReq,
];

const HISTORICAL: [P; 9] = [
    P::ProtoOaDealListReq,
    P::ProtoOaGetTickdataReq,
    P::ProtoOaGetTrendbarsReq,
    P::ProtoOaOrderListByPositionIdReq,
    P::ProtoOaDealOffsetListReq,
    P::ProtoOaOrderListReq,
    P::ProtoOaDealListByPositionIdReq,
    P::ProtoOaCashFlowHistoryListReq,
    P::ProtoOaOrderDetailsReq,
];

fn is_already_subscribed(code: &str) -> bool {
    code.eq_ignore_ascii_case("ALREADY_SUBSCRIBED")
}

fn is_token_error(code: &str) -> bool {
    code.to_ascii_uppercase().contains("TOKEN")
}

fn remote(code: String, description: Option<String>) -> SessionError {
    if is_token_error(&code) {
        // The venue's description stays with the code: an order refused for a token reason keeps its reason.
        SessionError::TokenInvalidated(match description.as_deref() {
            Some(d) if !d.is_empty() => format!("{code}: {d}"),
            _ => code,
        })
    } else {
        SessionError::Remote {
            code,
            description: description.unwrap_or_default(),
        }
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
        return Err(SessionError::Protocol(format!(
            "expected payload type {}, got {}",
            expect as u32, m.payload_type
        )));
    }
    M::decode(m.payload.as_deref().unwrap_or_default())
        .map_err(|e| SessionError::Protocol(format!("undecodable payload {}: {e}", m.payload_type)))
}

/// Publishes a message that answers no pending request.
fn dispatch(shared: &Shared, m: ProtoMessage) {
    let body = m.payload.as_deref().unwrap_or_default();
    let t = m.payload_type;
    // Token-bearing responses are never published.
    if t == ProtoPayloadType::HeartbeatEvent as u32
        || t == P::ProtoOaGetAccountsByAccessTokenRes as u32
        || t == P::ProtoOaRefreshTokenRes as u32
    {
        return;
    }
    if let Some(e) = as_error(&m) {
        match e {
            SessionError::Remote { code, description } => {
                shared.emit(SessionEvent::Remote { code, description })
            }
            SessionError::TokenInvalidated(r) => shared.emit(SessionEvent::TokenInvalidated(r)),
            // A malformed error frame ends nothing: report it as a non-fatal event.
            other => shared.emit(SessionEvent::Remote {
                code: "UNDECODABLE_ERROR".into(),
                description: other.to_string(),
            }),
        }
        return;
    }
    let event = if t == P::ProtoOaSpotEvent as u32 {
        // Spots take their own lossless path and publish no event.
        if let Ok(spot) = ProtoOaSpotEvent::decode(body) {
            // A data cut drops the spots of its symbols, whenever the venue still sends them.
            #[cfg(feature = "fault-switches")]
            if shared.fault.is_cut(spot.symbol_id) {
                return;
            }
            shared.feed(&SpotFeed::Spot(spot));
        }
        return;
    } else if t == P::ProtoOaExecutionEvent as u32 {
        ProtoOaExecutionEvent::decode(body)
            .ok()
            .map(SessionEvent::Execution)
    } else if t == P::ProtoOaOrderErrorEvent as u32 {
        ProtoOaOrderErrorEvent::decode(body)
            .ok()
            .map(SessionEvent::OrderError)
    } else if t == P::ProtoOaAccountsTokenInvalidatedEvent as u32 {
        let reason = ProtoOaAccountsTokenInvalidatedEvent::decode(body)
            .ok()
            .and_then(|e| e.reason);
        Some(SessionEvent::TokenInvalidated(
            reason.unwrap_or_else(|| "token invalidated".into()),
        ))
    } else {
        Some(SessionEvent::Other(Unclassified(m)))
    };
    if let Some(e) = event {
        shared.emit(e);
    }
}

async fn send<S: AsyncRead + AsyncWrite + Unpin>(
    ws: &mut WebSocketStream<S>,
    m: &ProtoMessage,
) -> Result<(), SessionError> {
    ws.send(Ws::Binary(encode_ws(m).into()))
        .await
        .map_err(|_| SessionError::Connect("connection closed".into()))
}

/// Sends one handshake request and waits for its answer; other messages are published.
async fn exchange<M: Message>(
    ws: &mut Socket,
    shared: &Shared,
    cfg: &SessionConfig,
    ptype: P,
    req: &M,
    expect: P,
) -> Result<ProtoMessage, SessionError> {
    let id = format!("tb-hs-{}", ptype as u32);
    send(ws, &wrap(ptype as u32, req, Some(id.clone()))).await?;
    let deadline = Instant::now() + cfg.request_timeout;
    loop {
        let next = tokio::select! {
            () = sleep_until(deadline) => return Err(SessionError::Connect("handshake timed out".into())),
            next = ws.next() => next,
        };
        let m = match next {
            Some(Ok(Ws::Binary(b))) => {
                decode_ws(&b).map_err(|e| SessionError::Protocol(e.to_string()))?
            }
            Some(Ok(Ws::Close(_))) | None | Some(Err(_)) => {
                return Err(SessionError::Connect(
                    "connection closed during the handshake".into(),
                ));
            }
            Some(Ok(_)) => continue,
        };
        if m.client_msg_id.as_deref() == Some(id.as_str()) {
            if let Some(e) = as_error(&m) {
                return Err(e);
            }
            if m.payload_type != expect as u32 {
                return Err(SessionError::Protocol(format!(
                    "expected payload type {}, got {}",
                    expect as u32, m.payload_type
                )));
            }
            return Ok(m);
        }
        // An uncorrelated error or a token invalidation will not be followed by the answer.
        if let Some(e) = as_error(&m) {
            return Err(e);
        }
        if m.payload_type == P::ProtoOaAccountsTokenInvalidatedEvent as u32 {
            let reason = ProtoOaAccountsTokenInvalidatedEvent::decode(
                m.payload.as_deref().unwrap_or_default(),
            )
            .ok()
            .and_then(|e| e.reason);
            return Err(SessionError::TokenInvalidated(
                reason.unwrap_or_else(|| "token invalidated".into()),
            ));
        }
        dispatch(shared, m);
    }
}

/// Connects and runs the startup sequence, then re-subscribes the active spots.
async fn establish(
    cfg: &SessionConfig,
    creds: &Credentials,
    shared: &Shared,
    spots: &mut Spots,
) -> Result<Socket, SessionError> {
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
    exchange(
        &mut ws,
        shared,
        cfg,
        P::ProtoOaApplicationAuthReq,
        &app,
        P::ProtoOaApplicationAuthRes,
    )
    .await?;

    let list = ProtoOaGetAccountListByAccessTokenReq {
        access_token: creds.access_token.expose().into(),
        ..Default::default()
    };
    let res = exchange(
        &mut ws,
        shared,
        cfg,
        P::ProtoOaGetAccountsByAccessTokenReq,
        &list,
        P::ProtoOaGetAccountsByAccessTokenRes,
    )
    .await?;
    let list: ProtoOaGetAccountListByAccessTokenRes =
        decode(&res, P::ProtoOaGetAccountsByAccessTokenRes)?;

    // Demo guard (S2): the configured account must be listed and every entry for it must be
    // explicitly demo. A missing `isLive` counts as live. Nothing is authenticated before this.
    let ours: Vec<_> = list
        .ctid_trader_account
        .iter()
        .filter(|a| i64::try_from(a.ctid_trader_account_id) == Ok(cfg.ctid_trader_account_id))
        .collect();
    if ours.is_empty() || ours.iter().any(|a| a.is_live != Some(false)) {
        return Err(SessionError::Refused(format!(
            "account {} is live, not reported as demo, or not in the token's account list",
            cfg.ctid_trader_account_id
        )));
    }

    *shared.entry.lock().unwrap_or_else(|e| e.into_inner()) = ours.first().map(|a| (*a).clone());

    let auth = ProtoOaAccountAuthReq {
        ctid_trader_account_id: cfg.ctid_trader_account_id,
        access_token: creds.access_token.expose().into(),
        ..Default::default()
    };
    exchange(
        &mut ws,
        shared,
        cfg,
        P::ProtoOaAccountAuthReq,
        &auth,
        P::ProtoOaAccountAuthRes,
    )
    .await?;

    // A toggle can arrive while the reconnect is authenticating. Use the current cut at the first subscription.
    #[cfg(feature = "fault-switches")]
    {
        *spots = shared.fault.filter(spots);
    }
    subscribe_all_handshake(&mut ws, shared, cfg, spots).await?;
    Ok(ws)
}

async fn subscribe_all_handshake(
    ws: &mut Socket,
    shared: &Shared,
    cfg: &SessionConfig,
    spots: &Spots,
) -> Result<(), SessionError> {
    if !spots.is_empty() {
        let ids: Vec<i64> = spots.iter().copied().collect();
        match subscribe_handshake(ws, shared, cfg, &ids).await {
            Ok(()) => {}
            // An error that names no symbol says nothing about which of them are subscribed:
            // resolve the batch symbol by symbol, where already subscribed is the wanted state.
            Err(SessionError::Remote { code, .. })
                if is_already_subscribed(&code) && ids.len() > 1 =>
            {
                for id in ids {
                    match subscribe_handshake(ws, shared, cfg, &[id]).await {
                        Ok(()) => {}
                        Err(SessionError::Remote { code, .. }) if is_already_subscribed(&code) => {}
                        Err(e) => return Err(e),
                    }
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Subscribes `ids` during the handshake; an `ALREADY_SUBSCRIBED` answer for a single symbol is the
/// state that is wanted.
async fn subscribe_handshake(
    ws: &mut Socket,
    shared: &Shared,
    cfg: &SessionConfig,
    ids: &[i64],
) -> Result<(), SessionError> {
    let sub = ProtoOaSubscribeSpotsReq {
        ctid_trader_account_id: cfg.ctid_trader_account_id,
        symbol_id: ids.to_vec(),
        subscribe_to_spot_timestamp: Some(true),
        ..Default::default()
    };
    match exchange(
        ws,
        shared,
        cfg,
        P::ProtoOaSubscribeSpotsReq,
        &sub,
        P::ProtoOaSubscribeSpotsRes,
    )
    .await
    {
        Ok(_) => Ok(()),
        Err(SessionError::Remote { code, .. })
            if is_already_subscribed(&code) && ids.len() == 1 =>
        {
            Ok(())
        }
        Err(e) => Err(e),
    }
}

/// Unsubscribes `ids` during the handshake, after a release raced it, within the request rate limit. Only a
/// "not subscribed" answer is benign (the venue holds nothing to take back); any other refusal is retryable, so the
/// connection is not reported as established while the venue still streams the released symbols.
async fn unsubscribe_handshake(
    ws: &mut Socket,
    shared: &Shared,
    cfg: &SessionConfig,
    limiter: &Mutex<RateLimiter>,
    ids: Vec<i64>,
) -> Result<(), SessionError> {
    let at = limiter
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .schedule(Instant::now(), false);
    sleep_until(at).await;
    let req = ProtoOaUnsubscribeSpotsReq {
        ctid_trader_account_id: cfg.ctid_trader_account_id,
        symbol_id: ids,
        ..Default::default()
    };
    match exchange(
        ws,
        shared,
        cfg,
        P::ProtoOaUnsubscribeSpotsReq,
        &req,
        P::ProtoOaUnsubscribeSpotsRes,
    )
    .await
    {
        Err(SessionError::Remote { code, .. })
            if code.to_ascii_uppercase().contains("NOT_SUBSCRIBED") =>
        {
            Ok(())
        }
        Err(SessionError::Remote { code, .. }) => Err(SessionError::Connect(format!(
            "the venue refused to unsubscribe released spots ({code})"
        ))),
        other => other.map(|_| ()),
    }
}

enum End {
    Lost,
    Dropped,
}

fn fail_pending(pending: &mut HashMap<String, Pending>) {
    for (id, p) in pending.drain() {
        let _ = p.reply.send(Err(SessionError::UnknownOutcome {
            client_msg_id: id,
            reason: UnknownReason::ConnectionLost,
        }));
    }
}

// A canceled write always ends this connection: its partially written socket is never reused.
async fn send_before<S: AsyncRead + AsyncWrite + Unpin>(
    ws: &mut WebSocketStream<S>,
    m: &ProtoMessage,
    deadline: Instant,
) -> Result<(), SessionError> {
    tokio::time::timeout_at(deadline, send(ws, m))
        .await
        .map_err(|_| SessionError::Connect("connection write timed out".into()))?
}

/// `event`, but never once `deadline` has passed, also when it passes while the loop is waiting. For the branches
/// that write: past the deadline they must not win over a frame, and they take nothing.
async fn in_time<F: Future>(deadline: Instant, event: F) -> F::Output {
    let mut event = pin!(event);
    poll_fn(|cx| {
        if Instant::now() < deadline {
            event.as_mut().poll(cx)
        } else {
            Poll::Pending
        }
    })
    .await
}

/// Serves one connection until it is lost or every handle is dropped.
async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
    ws: &mut WebSocketStream<S>,
    rx: &mut mpsc::Receiver<Cmd>,
    pending: &mut HashMap<String, Pending>,
    spots: &mut Spots,
    shared: &Shared,
    cfg: &SessionConfig,
) -> End {
    let mut tick = interval_at(
        Instant::now() + cfg.heartbeat_interval,
        cfg.heartbeat_interval,
    );
    let mut received_at = Instant::now();
    let mut probed = false;
    // This reserved id never enters pending; late answers and errors stay private too.
    const PROBE_ID: &str = "tb-silence";
    loop {
        let deadline = received_at + cfg.silence_timeout;
        let frame = if Instant::now() < deadline {
            // The branches stay unordered, so a flood of frames starves none of them. Those that write end the
            // turn themselves; only a read frame goes on past this block.
            tokio::select! {
                _ = in_time(deadline, sleep_until(received_at + cfg.silence_timeout / 2)), if !probed => {
                    probed = true;
                    let probe = wrap(P::ProtoOaVersionReq as u32, &ProtoOaVersionReq::default(), Some(PROBE_ID.into()));
                    if send_before(ws, &probe, deadline).await.is_err() {
                        return End::Lost;
                    }
                    continue;
                }
                cmd = in_time(deadline, rx.recv()) => {
                    let Some(Cmd { id, msg, reply, effect }) = cmd else { return End::Dropped };
                    // A release changes the record at once, whatever happens to the write: a reconnect
                    // must never bring the symbols back.
                    if let Effect::Release(ids) = &effect {
                        for id in ids {
                            spots.remove(id);
                        }
                        // A subscribe still in flight must not record what was released after it was sent.
                        for p in pending.values_mut() {
                            if let Effect::Subscribe { ids: sent, .. } = &mut p.effect {
                                sent.retain(|s| !ids.contains(s));
                            }
                        }
                    }
                    // The caller already gave up (timeout): the request must not reach the wire, except a
                    // release, whose unsubscribe the venue still needs.
                    if reply.is_closed() && !matches!(effect, Effect::Release(_)) {
                        continue;
                    }
                    pending.insert(id, Pending { reply, effect });
                    if send_before(ws, &msg, deadline).await.is_err() {
                        return End::Lost;
                    }
                    continue;
                }
                _ = in_time(deadline, tick.tick()) => {
                    // Callers that timed out dropped their receiver; forget their entries, except
                    // subscription changes, whose late answer still decides the subscription set.
                    pending.retain(|_, p| !p.reply.is_closed() || !matches!(p.effect, Effect::None));
                    let hb = wrap(ProtoPayloadType::HeartbeatEvent as u32, &ProtoHeartbeatEvent::default(), None);
                    if send_before(ws, &hb, deadline).await.is_err() {
                        return End::Lost;
                    }
                    continue;
                }
                () = in_time(deadline, shared.fault_notification()) => {
                    #[cfg(feature = "fault-switches")]
                    while let Some(event) = shared.fault.pop() {
                        match event {
                            crate::fault::Event::DataToggle => {
                                if let Some(wire) = shared.fault.toggle_data_now(spots) {
                                    let m = shared.fault.request(wire);
                                    if send_before(ws, &m, deadline).await.is_err() {
                                        return End::Lost;
                                    }
                                }
                            }
                            crate::fault::Event::LinkCut => {
                                shared.fault.link_cut_now(spots);
                                return End::Lost;
                            }
                        }
                    }
                    continue;
                }
                frame = ws.next() => frame,
                // Only wakes the loop: the deadline is judged at its top.
                _ = sleep_until(deadline) => continue,
            }
        } else {
            // Past the deadline only a frame already there keeps the link, and it is looked for before anything is
            // written. The runtime first gets to see its sockets; the read then runs without the cooperative
            // budget, which could hide a frame that takes many reads.
            tokio::task::yield_now().await;
            let Some(frame) = tokio::task::unconstrained(ws.next()).now_or_never() else {
                return End::Lost;
            };
            frame
        };
        received_at = Instant::now();
        probed = false;
        match frame {
            Some(Ok(Ws::Binary(b))) => {
                let Ok(m) = decode_ws(&b) else {
                    return End::Lost;
                };
                if m.client_msg_id.as_deref() == Some(PROBE_ID) {
                    continue;
                }
                #[cfg(feature = "fault-switches")]
                if shared.fault.is_armed()
                    && m.client_msg_id
                        .as_deref()
                        .is_some_and(|id| id.starts_with("tb-fault-"))
                    && (m.payload_type == P::ProtoOaSubscribeSpotsRes as u32
                        || m.payload_type == P::ProtoOaUnsubscribeSpotsRes as u32)
                {
                    // Consume the switch's answer without changing the caller's subscription record.
                    // Venue errors and spots still go through the normal dispatch path.
                    continue;
                }
                let waiting = m.client_msg_id.as_ref().and_then(|id| pending.remove(id));
                match waiting {
                    Some(p) => {
                        // An execution event that answers a request is also published, before the answer
                        // resolves, so the subscribers (the one owner of execution events) see every event
                        // of an order in the venue's order. An order error answers the request only.
                        if m.payload_type == P::ProtoOaExecutionEvent as u32 {
                            dispatch(shared, m.clone());
                        }
                        let result = as_error(&m).map_or(Ok(m), Err);
                        // ALREADY_SUBSCRIBED is the state a subscription wants: record it so
                        // a reconnect re-subscribes it.
                        // For a batch it says nothing about which symbols are subscribed.
                        let already = matches!(&result, Err(SessionError::Remote { code, .. }) if is_already_subscribed(code))
                            && matches!(&p.effect, Effect::Subscribe { single: true, .. });
                        if result.is_ok() || already {
                            shared.apply(spots, p.effect);
                        }
                        let _ = p.reply.send(result);
                    }
                    None => dispatch(shared, m),
                }
            }
            Some(Ok(Ws::Close(_)) | Err(_)) | None => return End::Lost,
            Some(Ok(_)) => {}
        }
    }
}

fn is_transient(e: &SessionError) -> bool {
    matches!(e, SessionError::Connect(_))
}

/// Ends the session: no further connection attempts, queued requests answer `Closed`.
fn close(
    shared: &Shared,
    rx: &mut mpsc::Receiver<Cmd>,
    pending: &mut HashMap<String, Pending>,
    fatal: Option<SessionError>,
) {
    shared.state.send_replace(ConnState::Closed);
    fail_pending(pending);
    rx.close();
    while let Ok(c) = rx.try_recv() {
        let _ = c.reply.send(Err(SessionError::Closed));
    }
    if let Some(e) = fatal {
        shared.emit(SessionEvent::Fatal(e));
    }
    // The session is over: dropping the feed senders lets every consumer see its channel end, after the items
    // already queued.
    shared
        .feeds
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
}

/// What `establish_draining` ended with.
#[expect(
    clippy::large_enum_variant,
    reason = "short-lived value returned once per drain; boxing the socket result adds nothing"
)]
enum Draining {
    Ready(Result<Socket, SessionError>),
    /// Every handle was dropped: nobody is left to serve.
    Dropped,
}

/// Runs `establish` while answering every request that arrives meanwhile with `Disconnected`:
/// nothing is queued behind a connection that is not ready. A release is the exception: it drops
/// the symbols from `spots` and, when the handshake already subscribed them, unsubscribes them
/// before the connection is reported as established.
async fn establish_draining(
    cfg: &SessionConfig,
    creds: &Credentials,
    shared: &Shared,
    limiter: &Mutex<RateLimiter>,
    spots: &mut Spots,
    rx: &mut mpsc::Receiver<Cmd>,
) -> Draining {
    let mut snapshot = spots.clone();
    let mut ws = {
        let fut = establish(cfg, creds, shared, &mut snapshot);
        tokio::pin!(fut);
        loop {
            tokio::select! {
                r = &mut fut => break r,
                () = shared.fault_notification() => {
                    #[cfg(feature = "fault-switches")]
                    if let Err(e) = shared.handshake_faults(spots) {
                        return Draining::Ready(Err(e));
                    }
                }
                cmd = rx.recv() => match cmd {
                    Some(c) => {
                        let answer = match c.effect {
                            Effect::Release(ids) => {
                                for id in &ids {
                                    spots.remove(id);
                                }
                                Ok(ProtoMessage::default())
                            }
                            _ => Err(SessionError::Disconnected),
                        };
                        let _ = c.reply.send(answer);
                    }
                    None => return Draining::Dropped,
                },
            }
        }
    };
    // Whatever queued up before the state flips to connected was never written.
    while let Ok(c) = rx.try_recv() {
        let answer = match c.effect {
            Effect::Release(ids) => {
                for id in &ids {
                    spots.remove(id);
                }
                Ok(ProtoMessage::default())
            }
            _ => Err(SessionError::Disconnected),
        };
        let _ = c.reply.send(answer);
    }
    if let Ok(socket) = ws.as_mut() {
        #[cfg(not(feature = "fault-switches"))]
        {
            let removed: Vec<i64> = snapshot.difference(spots).copied().collect();
            if !removed.is_empty()
                && let Err(e) = unsubscribe_handshake(socket, shared, cfg, limiter, removed).await
            {
                return Draining::Ready(Err(e));
            }
        }
        #[cfg(feature = "fault-switches")]
        if let Err(e) = reconcile_fault_spots(socket, shared, cfg, limiter, spots, snapshot).await {
            return Draining::Ready(Err(e));
        }
    }
    Draining::Ready(ws)
}

/// Reconcile releases and toggles that raced the handshake, while still allowing an immediate link cut.
#[cfg(feature = "fault-switches")]
async fn reconcile_fault_spots(
    socket: &mut Socket,
    shared: &Shared,
    cfg: &SessionConfig,
    limiter: &Mutex<RateLimiter>,
    spots: &Spots,
    mut subscribed: Spots,
) -> Result<(), SessionError> {
    loop {
        shared.handshake_faults(spots)?;
        let desired = shared.fault.filter(spots);
        if subscribed == desired {
            return Ok(());
        }
        let removed: Vec<i64> = subscribed.difference(&desired).copied().collect();
        let added = desired.difference(&subscribed).copied().collect();
        {
            let change = async {
                if !removed.is_empty() {
                    unsubscribe_handshake(socket, shared, cfg, limiter, removed).await?;
                }
                subscribe_all_handshake(socket, shared, cfg, &added).await
            };
            tokio::pin!(change);
            loop {
                tokio::select! {
                    result = &mut change => {
                        result?;
                        break;
                    }
                    () = shared.fault_notification() => shared.handshake_faults(spots)?,
                }
            }
        }
        subscribed = desired;
    }
}

async fn run(
    mut ws: Socket,
    cfg: SessionConfig,
    creds: Credentials,
    shared: Arc<Shared>,
    limiter: Arc<Mutex<RateLimiter>>,
    mut rx: mpsc::Receiver<Cmd>,
) {
    let mut pending: HashMap<String, Pending> = HashMap::new();
    let mut spots = Spots::new();
    loop {
        if matches!(
            serve(&mut ws, &mut rx, &mut pending, &mut spots, &shared, &cfg).await,
            End::Dropped
        ) {
            close(&shared, &mut rx, &mut pending, None);
            return;
        }
        // The old socket must be gone before the reconnect delay starts, including a synthetic link loss.
        drop(ws);
        shared.state.send_replace(ConnState::Disconnected);
        fail_pending(&mut pending);
        shared.emit(SessionEvent::Disconnected);

        let mut backoff = cfg.backoff_initial;
        // A link cut makes the first attempt wait its own delay instead of the backoff.
        ws = loop {
            #[cfg(feature = "fault-switches")]
            let wait = shared.fault.take_link_delay().unwrap_or(backoff);
            #[cfg(not(feature = "fault-switches"))]
            let wait = backoff;
            let wake = Instant::now() + wait;
            // Requests that arrive while the socket is down are refused, not queued.
            loop {
                tokio::select! {
                    () = sleep_until(wake) => break,
                    () = shared.fault_notification() => {
                        // No socket to write to: a data toggle only changes what the next handshake subscribes.
                        #[cfg(feature = "fault-switches")]
                        while let Some(event) = shared.fault.pop() {
                            match event {
                                crate::fault::Event::DataToggle => {
                                    let _ = shared.fault.toggle_data_now(&spots);
                                }
                                crate::fault::Event::LinkCut => shared.fault.link_cut_ignored(),
                            }
                        }
                    }
                    cmd = rx.recv() => match cmd {
                        Some(c) => {
                            // The venue holds none of the recorded spots now, only this record
                            // would bring them back on the next connection.
                            let answer = match c.effect {
                                Effect::Release(ids) => {
                                    for id in &ids {
                                        spots.remove(id);
                                    }
                                    Ok(ProtoMessage::default())
                                }
                                _ => Err(SessionError::Disconnected),
                            };
                            let _ = c.reply.send(answer);
                        }
                        None => {
                            close(&shared, &mut rx, &mut pending, None);
                            return;
                        }
                    },
                }
            }
            match establish_draining(&cfg, &creds, &shared, &limiter, &mut spots, &mut rx).await {
                Draining::Ready(Ok(s)) => break s,
                Draining::Ready(Err(e)) if is_transient(&e) => {
                    backoff = next_backoff(backoff, cfg.backoff_max)
                }
                Draining::Ready(Err(e)) => {
                    close(&shared, &mut rx, &mut pending, Some(e));
                    return;
                }
                Draining::Dropped => {
                    close(&shared, &mut rx, &mut pending, None);
                    return;
                }
            }
        };
        shared.state.send_replace(ConnState::Connected);
        shared.emit(SessionEvent::Connected);
    }
}

impl Session {
    /// Validates the configuration and credentials, connects and runs the startup sequence
    /// once; a failure is returned to the caller. After that the background task owns
    /// reconnection.
    pub async fn connect(cfg: SessionConfig, creds: Credentials) -> Result<Session, SessionError> {
        #[cfg(feature = "fault-switches")]
        {
            Self::connect_configured(cfg, creds, crate::fault::FaultConfig::from_env()).await
        }
        #[cfg(not(feature = "fault-switches"))]
        Self::connect_inner(cfg, creds).await
    }

    /// [`Session::connect`] with explicit fault-switch settings instead of the process environment (tests).
    #[cfg(all(feature = "fault-switches", feature = "test-util"))]
    pub async fn connect_with_faults(
        cfg: SessionConfig,
        creds: Credentials,
        faults: crate::fault::FaultConfig,
    ) -> Result<Session, SessionError> {
        Self::connect_configured(cfg, creds, faults).await
    }

    #[cfg(feature = "fault-switches")]
    async fn connect_configured(
        cfg: SessionConfig,
        creds: Credentials,
        faults: crate::fault::FaultConfig,
    ) -> Result<Session, SessionError> {
        let signals = faults.armed && faults.signals;
        let fault = Arc::new(crate::fault::Faults::new(
            faults,
            cfg.ctid_trader_account_id,
        ));
        let session = Self::connect_inner(cfg, creds, fault).await?;
        if signals {
            let l = crate::fault::listen(session.shared.fault.clone())?;
            tokio::spawn(l.run(session.shared.state.subscribe()));
        }
        Ok(session)
    }

    /// The fault switches of this session; triggers do nothing unless armed.
    #[cfg(all(feature = "fault-switches", feature = "test-util"))]
    pub fn fault_switches(&self) -> Arc<crate::fault::Faults> {
        self.shared.fault.clone()
    }

    async fn connect_inner(
        mut cfg: SessionConfig,
        creds: Credentials,
        #[cfg(feature = "fault-switches")] fault: Arc<crate::fault::Faults>,
    ) -> Result<Session, SessionError> {
        validate_url(&cfg.url).map_err(SessionError::BadUrl)?;
        if creds.environment != "demo" {
            return Err(SessionError::Refused(
                "credentials must declare environment = \"demo\"".into(),
            ));
        }
        if cfg.heartbeat_interval.is_zero() {
            return Err(SessionError::Refused(
                "the heartbeat interval must not be zero".into(),
            ));
        }
        if cfg.silence_timeout.is_zero() {
            return Err(SessionError::Refused(
                "the silence timeout must not be zero".into(),
            ));
        }
        // A zero backoff would spin; the initial delay never exceeds the maximum.
        cfg.backoff_max = cfg.backoff_max.max(MIN_BACKOFF);
        cfg.backoff_initial = cfg.backoff_initial.clamp(MIN_BACKOFF, cfg.backoff_max);
        let (state, _) = watch::channel(ConnState::Disconnected);
        let (events, _) = broadcast::channel(1024);
        let shared = Arc::new(Shared {
            state,
            events,
            feeds: Mutex::new(Vec::new()),
            entry: Mutex::new(None),
            #[cfg(feature = "fault-switches")]
            fault,
        });
        let ws = establish(&cfg, &creds, &shared, &mut Spots::new()).await?;
        shared.state.send_replace(ConnState::Connected);
        shared.emit(SessionEvent::Connected);
        let (cmd, rx) = mpsc::channel(256);
        let limiter = Arc::new(Mutex::new(RateLimiter::default()));
        let session = Session {
            cmd,
            shared: shared.clone(),
            limiter: limiter.clone(),
            next_id: Arc::new(AtomicU64::new(1)),
            reserved_ids: Arc::new(Mutex::new(HashSet::new())),
            account: cfg.ctid_trader_account_id,
            request_timeout: cfg.request_timeout,
        };
        tokio::spawn(run(ws, cfg, creds, shared, limiter, rx));
        Ok(session)
    }

    /// The `ctidTraderAccountId` this session authenticated (after the demo guard). Every
    /// account-scoped request of the clients built on the session uses it.
    pub fn account(&self) -> i64 {
        self.account
    }

    /// The venue's account-list entry for [`Session::account`] (broker short name, trader login, `isLive`),
    /// recorded by the demo guard; it is what names the account (`docs/namespace-v2.md`).
    pub fn account_entry(&self) -> Option<ProtoOaCtidTraderAccount> {
        self.shared
            .entry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn state(&self) -> ConnState {
        *self.shared.state.borrow()
    }

    /// Venue events and connection changes from now on.
    pub fn subscribe_events(&self) -> broadcast::Receiver<SessionEvent> {
        self.shared.events.subscribe()
    }

    /// Every spot from now on, in the order the venue sent them, and the connection changes among them. The queue
    /// is unbounded: nothing is dropped between the venue and the reader, so a data client never has a silent gap.
    /// Subscribe before the spot subscription is sent. The channel ends when the session closes for good; on a closed
    /// session the receiver is already closed.
    pub fn subscribe_spot_feed(&self) -> mpsc::UnboundedReceiver<SpotFeed> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut feeds = self
            .shared
            .feeds
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // On a closed session the sender is dropped at once: the receiver is already closed. The state is checked
        // under the lock that `close` takes to clear the feeds, so a late feed is never left open.
        if *self.shared.state.borrow() != ConnState::Closed {
            feeds.push(tx);
        }
        rx
    }

    /// Sends one request and waits for its answer. Trading-state requests and the
    /// authentication requests are refused before anything is written. A request that gets no
    /// answer resolves as [`SessionError::UnknownOutcome`] and is never resent.
    pub async fn request<M: Message>(
        &self,
        payload_type: u32,
        msg: &M,
    ) -> Result<ProtoMessage, SessionError> {
        self.send_request(payload_type, msg, Effect::None, None)
            .await
    }

    /// [`Session::request`] with a `clientMsgId` chosen by the caller, for a request whose venue events echo it
    /// (cTrader copies the `clientMsgId` of a `ProtoOAClosePositionReq` into `order.clientOrderId` of the closing
    /// order's events, which reach the subscribers before the request resolves). Same allow-list, correlation,
    /// timeout and never-resend behavior as `request`. An id that is empty, starts with `tb-` (the prefix the
    /// session names its own requests with) or equals the id of a request still pending is refused before anything
    /// is written. An id whose request ended with an unknown outcome stays reserved: the same id is never sent
    /// twice, so nothing is resent under it.
    pub async fn request_with_id<M: Message>(
        &self,
        client_msg_id: &str,
        payload_type: u32,
        msg: &M,
    ) -> Result<ProtoMessage, SessionError> {
        self.send_request(payload_type, msg, Effect::None, Some(client_msg_id))
            .await
    }

    /// Reserves a caller-chosen `clientMsgId`, or refuses it locally.
    fn reserve_id(&self, id: &str) -> Result<IdReservation, SessionError> {
        if id.is_empty() {
            return Err(SessionError::Refused(
                "the client message id must not be empty".into(),
            ));
        }
        if id.starts_with("tb-") {
            return Err(SessionError::Refused(format!(
                "the client message id {id:?} starts with \"tb-\", the prefix the session names its own requests with"
            )));
        }
        if !self
            .reserved_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id.to_string())
        {
            return Err(SessionError::Refused(format!(
                "the client message id {id:?} belongs to a request that is still pending or whose outcome is unknown"
            )));
        }
        Ok(IdReservation {
            ids: self.reserved_ids.clone(),
            id: id.to_string(),
            keep: false,
        })
    }

    fn require_connected(&self) -> Result<(), SessionError> {
        match self.state() {
            ConnState::Closed => Err(SessionError::Closed),
            ConnState::Disconnected => Err(SessionError::Disconnected),
            ConnState::Connected => Ok(()),
        }
    }

    async fn send_request<M: Message>(
        &self,
        payload_type: u32,
        msg: &M,
        effect: Effect,
        client_msg_id: Option<&str>,
    ) -> Result<ProtoMessage, SessionError> {
        if !ALLOWED.iter().any(|&t| t as u32 == payload_type) {
            return Err(SessionError::Refused(format!(
                "payload type {payload_type} is not available through this session"
            )));
        }
        // Held until the request ends, so a second request cannot take the id while this one is pending.
        let mut reservation = client_msg_id.map(|id| self.reserve_id(id)).transpose()?;
        self.require_connected()?;
        let historical = HISTORICAL.iter().any(|&t| t as u32 == payload_type);
        let at = self
            .limiter
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .schedule(Instant::now(), historical);
        sleep_until(at).await;
        // The connection may have dropped while the limiter held the request back.
        self.require_connected()?;

        let id = client_msg_id.map_or_else(
            || format!("tb-{}", self.next_id.fetch_add(1, Ordering::Relaxed)),
            str::to_string,
        );
        let (reply, answer) = oneshot::channel();
        let cmd = Cmd {
            id: id.clone(),
            msg: wrap(payload_type, msg, Some(id.clone())),
            reply,
            effect,
        };
        self.cmd.send(cmd).await.map_err(|_| SessionError::Closed)?;
        // From here the connection task owns the request and its frame may be on the wire: until an answer shows
        // the outcome, the id stays reserved, also if this future is dropped (a timeout around the call, `select!`,
        // an aborted task). Sending on the channel is cancel-safe: a future dropped before this point sent nothing.
        if let Some(reservation) = reservation.as_mut() {
            reservation.keep = true;
        }
        let unknown = |reason| SessionError::UnknownOutcome {
            client_msg_id: id.clone(),
            reason,
        };
        let result = match timeout(self.request_timeout, answer).await {
            Err(_) => Err(unknown(UnknownReason::Timeout)),
            Ok(Err(_)) => Err(unknown(UnknownReason::ConnectionLost)),
            Ok(Ok(r)) => r,
        };
        // The outcome is known when an answer arrived (a result, or an error answer from cTrader) or the request
        // was never written (`Disconnected`, `Closed`): the id is free again. A timeout, a lost connection or an
        // answer that cannot be decoded leaves it unknown, and the id reserved.
        if let Some(reservation) = reservation.as_mut() {
            reservation.keep = matches!(
                &result,
                Err(SessionError::UnknownOutcome { .. } | SessionError::Protocol(_))
            );
        }
        result
    }

    async fn call<M: Message, R: Message + Default>(
        &self,
        req: P,
        msg: &M,
        res: P,
    ) -> Result<R, SessionError> {
        decode(&self.request(req as u32, msg).await?, res)
    }

    pub async fn symbols_list(&self) -> Result<ProtoOaSymbolsListRes, SessionError> {
        let req = ProtoOaSymbolsListReq {
            ctid_trader_account_id: self.account,
            ..Default::default()
        };
        self.call(P::ProtoOaSymbolsListReq, &req, P::ProtoOaSymbolsListRes)
            .await
    }

    pub async fn symbol_by_id(&self, ids: Vec<i64>) -> Result<ProtoOaSymbolByIdRes, SessionError> {
        let req = ProtoOaSymbolByIdReq {
            ctid_trader_account_id: self.account,
            symbol_id: ids,
            ..Default::default()
        };
        self.call(P::ProtoOaSymbolByIdReq, &req, P::ProtoOaSymbolByIdRes)
            .await
    }

    /// Subscribes to spots with the server timestamp; the background task records the symbols
    /// when the answer arrives (even a late one) and re-subscribes them after every reconnect.
    /// `ALREADY_SUBSCRIBED` for a single symbol counts as success. For a batch it says nothing about
    /// which symbols are subscribed: nothing is recorded and the error is returned, so the caller
    /// resolves the batch symbol by symbol.
    pub async fn subscribe_spots(
        &self,
        ids: Vec<i64>,
    ) -> Result<ProtoOaSubscribeSpotsRes, SessionError> {
        let single = ids.len() == 1;
        let req = ProtoOaSubscribeSpotsReq {
            ctid_trader_account_id: self.account,
            symbol_id: ids.clone(),
            subscribe_to_spot_timestamp: Some(true),
            ..Default::default()
        };
        match self
            .send_request(
                P::ProtoOaSubscribeSpotsReq as u32,
                &req,
                Effect::Subscribe { ids, single },
                None,
            )
            .await
        {
            Ok(res) => decode(&res, P::ProtoOaSubscribeSpotsRes),
            // Already subscribed on the server side is the state the caller wants.
            Err(SessionError::Remote { code, .. }) if single && is_already_subscribed(&code) => {
                Ok(ProtoOaSubscribeSpotsRes {
                    ctid_trader_account_id: self.account,
                    ..Default::default()
                })
            }
            Err(e) => Err(e),
        }
    }

    pub async fn unsubscribe_spots(
        &self,
        ids: Vec<i64>,
    ) -> Result<ProtoOaUnsubscribeSpotsRes, SessionError> {
        let req = ProtoOaUnsubscribeSpotsReq {
            ctid_trader_account_id: self.account,
            symbol_id: ids.clone(),
            ..Default::default()
        };
        let res = self
            .send_request(
                P::ProtoOaUnsubscribeSpotsReq as u32,
                &req,
                Effect::Unsubscribe(ids),
                None,
            )
            .await?;
        decode(&res, P::ProtoOaUnsubscribeSpotsRes)
    }

    /// Releases spot subscriptions in whatever state the connection is in, as one operation: the
    /// session's record drops the symbols at once, so no reconnect (not one that is backing off, nor
    /// one in its handshake) re-subscribes them. While serving, the venue is told with an
    /// unsubscribe; while the socket is down or being established it holds nothing (or the handshake
    /// takes the symbols back before it reports connected), so nothing extra is written. The
    /// result is that of the unsubscribe when one was written; an error never revives a symbol.
    pub async fn release_spots(&self, ids: Vec<i64>) -> Result<(), SessionError> {
        if ids.is_empty() {
            return Ok(());
        }
        if self.state() == ConnState::Closed {
            return Err(SessionError::Closed);
        }
        // Like every other request, the unsubscribe takes its slot in the rate limiter (a request the socket
        // being down never writes still takes one: the background task decides what is written).
        let at = self
            .limiter
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .schedule(Instant::now(), false);
        sleep_until(at).await;
        if self.state() == ConnState::Closed {
            return Err(SessionError::Closed);
        }
        let id = format!("tb-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        let req = ProtoOaUnsubscribeSpotsReq {
            ctid_trader_account_id: self.account,
            symbol_id: ids.clone(),
            ..Default::default()
        };
        let (reply, answer) = oneshot::channel();
        let cmd = Cmd {
            id: id.clone(),
            msg: wrap(P::ProtoOaUnsubscribeSpotsReq as u32, &req, Some(id.clone())),
            reply,
            effect: Effect::Release(ids),
        };
        self.cmd.send(cmd).await.map_err(|_| SessionError::Closed)?;
        match timeout(self.request_timeout, answer).await {
            Err(_) => Err(SessionError::UnknownOutcome {
                client_msg_id: id,
                reason: UnknownReason::Timeout,
            }),
            Ok(Err(_)) => Err(SessionError::UnknownOutcome {
                client_msg_id: id,
                reason: UnknownReason::ConnectionLost,
            }),
            Ok(Ok(r)) => r.map(|_| ()),
        }
    }

    pub async fn trader(&self) -> Result<ProtoOaTraderRes, SessionError> {
        let req = ProtoOaTraderReq {
            ctid_trader_account_id: self.account,
            ..Default::default()
        };
        self.call(P::ProtoOaTraderReq, &req, P::ProtoOaTraderRes)
            .await
    }

    pub async fn reconcile(&self) -> Result<ProtoOaReconcileRes, SessionError> {
        let req = ProtoOaReconcileReq {
            ctid_trader_account_id: self.account,
            ..Default::default()
        };
        self.call(P::ProtoOaReconcileReq, &req, P::ProtoOaReconcileRes)
            .await
    }

    /// Read-only order history, newest first.
    pub async fn order_list(
        &self,
        from_ms: i64,
        to_ms: i64,
    ) -> Result<ProtoOaOrderListRes, SessionError> {
        self.call(
            P::ProtoOaOrderListReq,
            &ProtoOaOrderListReq {
                ctid_trader_account_id: self.account,
                from_timestamp: Some(from_ms),
                to_timestamp: Some(to_ms),
                ..Default::default()
            },
            P::ProtoOaOrderListRes,
        )
        .await
    }

    /// Read-only details, including all deals of the order regardless of the history window.
    pub async fn order_details(
        &self,
        order_id: i64,
    ) -> Result<ProtoOaOrderDetailsRes, SessionError> {
        self.call(
            P::ProtoOaOrderDetailsReq,
            &ProtoOaOrderDetailsReq {
                ctid_trader_account_id: self.account,
                order_id,
                ..Default::default()
            },
            P::ProtoOaOrderDetailsRes,
        )
        .await
    }

    pub async fn deal_list(
        &self,
        from_ms: i64,
        to_ms: i64,
        max_rows: Option<i32>,
    ) -> Result<ProtoOaDealListRes, SessionError> {
        let req = ProtoOaDealListReq {
            ctid_trader_account_id: self.account,
            from_timestamp: Some(from_ms),
            to_timestamp: Some(to_ms),
            max_rows,
            ..Default::default()
        };
        self.call(P::ProtoOaDealListReq, &req, P::ProtoOaDealListRes)
            .await
    }
}

#[cfg(all(test, feature = "fault-switches"))]
mod tests {
    use super::*;

    #[test]
    fn resubscribing_during_a_cut_restores_spots_without_resending() {
        let (cfg, _) = crate::fault::FaultConfig::parse(Some("1"), None);
        let (feed_tx, mut feed) = mpsc::unbounded_channel();
        let shared = Shared {
            state: watch::channel(ConnState::Connected).0,
            events: broadcast::channel(1).0,
            feeds: Mutex::new(vec![feed_tx]),
            entry: Mutex::new(None),
            fault: Arc::new(crate::fault::Faults::new(cfg, 1)),
        };
        let mut spots = Spots::from([1, 2]);
        assert!(matches!(
            shared.fault.toggle_data_now(&spots),
            Some(crate::fault::Wire::Unsubscribe(ids)) if ids == [1, 2]
        ));
        shared.apply(
            &mut spots,
            Effect::Subscribe {
                ids: vec![1],
                single: true,
            },
        );
        for symbol_id in [1, 2] {
            dispatch(
                &shared,
                wrap(
                    P::ProtoOaSpotEvent as u32,
                    &ProtoOaSpotEvent {
                        ctid_trader_account_id: 1,
                        symbol_id,
                        bid: Some(110_001),
                        ask: Some(110_021),
                        ..Default::default()
                    },
                    None,
                ),
            );
        }
        let mut delivered = Vec::new();
        while let Ok(SpotFeed::Spot(spot)) = feed.try_recv() {
            delivered.push(spot.symbol_id);
        }
        let reconnect = shared.fault.filter(&spots);
        let wire = shared.fault.toggle_data_now(&spots).unwrap();
        let msg = shared.fault.request(wire);
        let restored: ProtoOaSubscribeSpotsReq = decode(&msg, P::ProtoOaSubscribeSpotsReq).unwrap();
        assert_eq!(
            (delivered, reconnect, restored.symbol_id),
            (vec![1], Spots::from([1]), vec![2])
        );
        assert_eq!(shared.fault.filter(&spots), spots);
    }

    #[tokio::test]
    async fn failed_connect_preserves_default_signal_dispositions() {
        use std::os::unix::process::ExitStatusExt;
        use std::process::Command;
        use tokio::signal::unix::SignalKind;

        const CHILD: &str = "TICKBREW_TEST_REFUSED_CONNECT_SIGNAL";
        if let Ok(signal) = std::env::var(CHILD) {
            let creds = toml::from_str(
                r#"
environment = "demo"
client_id = "test"
client_secret = "test"
access_token = "test"
refresh_token = "test"
"#,
            )
            .unwrap();
            let result = Session::connect(SessionConfig::new("invalid", 1), creds).await;
            assert!(matches!(result, Err(SessionError::BadUrl(_))));
            assert!(
                Command::new("kill")
                    .arg(signal)
                    .arg(std::process::id().to_string())
                    .status()
                    .unwrap()
                    .success()
            );
            return;
        }

        for (signal, kind) in [
            ("-USR1", SignalKind::user_defined1()),
            ("-USR2", SignalKind::user_defined2()),
        ] {
            let output = Command::new("sh")
                .args(["-c", "trap - USR1 USR2; exec \"$@\"", "sh"])
                .arg(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "session::tests::failed_connect_preserves_default_signal_dispositions",
                    "--nocapture",
                ])
                .env(CHILD, signal)
                .env(crate::fault::ENV_ARM, "1")
                .output()
                .unwrap();
            assert_eq!(
                output.status.signal(),
                Some(kind.as_raw_value()),
                "{signal}: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}

#[cfg(test)]
mod silence_tests {
    use super::*;
    use std::pin::Pin;
    use tokio::io::{AsyncWriteExt, DuplexStream, duplex};
    use tokio::net::TcpListener;
    use tokio::task::yield_now;
    use tokio_tungstenite::accept_async;
    use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};

    type Venue = WebSocketStream<TcpStream>;

    async fn link() -> (Socket, Venue) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (client, venue) = tokio::join!(connect_async(url), async {
            let (tcp, _) = listener.accept().await.unwrap();
            // Each frame leaves at once: none waits for the acknowledgement of the one before it.
            tcp.set_nodelay(true).unwrap();
            accept_async(tcp).await.unwrap()
        });
        (client.unwrap().0, venue)
    }

    type Pipe = WebSocketStream<DuplexStream>;

    /// A link in memory, where all that was written is there to be read, whatever the machine's socket buffers
    /// hold. The client reads at most `read` bytes at a time.
    async fn pipe(client: DuplexStream, venue: DuplexStream, read: usize) -> (Pipe, Pipe) {
        let config = WebSocketConfig::default().read_buffer_size(read);
        (
            WebSocketStream::from_raw_socket(client, Role::Client, Some(config)).await,
            WebSocketStream::from_raw_socket(venue, Role::Server, None).await,
        )
    }

    fn command(id: &str) -> (Cmd, oneshot::Receiver<Result<ProtoMessage, SessionError>>) {
        let (reply, answer) = oneshot::channel();
        let cmd = Cmd {
            id: id.into(),
            msg: wrap(
                P::ProtoOaVersionReq as u32,
                &ProtoOaVersionReq::default(),
                Some(id.into()),
            ),
            reply,
            effect: Effect::None,
        };
        (cmd, answer)
    }

    /// Polls until the loop publishes an event, a few times at most: the link must hold meanwhile.
    async fn until_an_event<F: Future<Output = End>>(
        mut serving: Pin<&mut F>,
        events: &mut broadcast::Receiver<SessionEvent>,
    ) -> SessionEvent {
        for _ in 0..10 {
            assert!(
                poll_once(serving.as_mut()).await.is_pending(),
                "the link was lost with a frame there"
            );
            if let Ok(event) = events.try_recv() {
                return event;
            }
            yield_now().await;
        }
        panic!("the frame was not read");
    }

    // S2: a frame that takes more reads than the cooperative budget allows, there when the deadline passes,
    // is read whole.
    #[tokio::test]
    async fn big_frame_already_there_keeps_the_link() {
        // A deadline that passes while the loop waits, and one already past when the loop comes to its top.
        for silence in [Duration::from_millis(200), Duration::ZERO] {
            let (client, venue) = duplex(4 << 20);
            // 1.5 MiB read 4 KiB at a time: 384 reads, three times the budget.
            let (mut ws, mut venue) = pipe(client, venue, 4 << 10).await;
            let (shared, mut events) = shared();
            let cfg = config(silence);
            let (_tx, mut rx) = mpsc::channel(1);
            let (mut pending, mut spots) = (HashMap::new(), Spots::new());
            let mut serving = pin!(serve(
                &mut ws,
                &mut rx,
                &mut pending,
                &mut spots,
                &shared,
                &cfg
            ));
            if !silence.is_zero() {
                assert!(poll_once(serving.as_mut()).await.is_pending());
                // The probe goes first, so only the read and the deadline are left to happen.
                pass(silence / 2).await;
                assert!(poll_once(serving.as_mut()).await.is_pending());
            }
            let big = ProtoOaVersionRes {
                version: "x".repeat(3 << 19),
                ..Default::default()
            };
            let big = wrap(P::ProtoOaVersionRes as u32, &big, None);
            venue
                .send(Ws::Binary(encode_ws(&big).into()))
                .await
                .unwrap();
            pass(silence / 2).await;
            let event = until_an_event(serving.as_mut(), &mut events).await;
            assert!(matches!(event, SessionEvent::Other(_)), "{event:?}");
        }
    }

    // S2: past the deadline, a frame already there is processed before a queued command is written.
    #[tokio::test]
    async fn past_the_deadline_the_frame_is_processed_before_the_command() {
        let silence = Duration::from_millis(50);
        let (client, venue) = duplex(1 << 20);
        let (mut ws, mut venue) = pipe(client, venue, 128 << 10).await;
        let (shared, mut events) = shared();
        let cfg = config(silence);
        let (tx, mut rx) = mpsc::channel(1);
        let (mut pending, mut spots) = (HashMap::new(), Spots::new());
        let mut serving = pin!(serve(
            &mut ws,
            &mut rx,
            &mut pending,
            &mut spots,
            &shared,
            &cfg
        ));
        assert!(poll_once(serving.as_mut()).await.is_pending());
        for round in 0..30 {
            // The frame carries the command's id: had the command been taken first, the frame would answer it
            // and publish nothing.
            let id = format!("tb-{round}");
            let (cmd, mut answer) = command(&id);
            assert!(tx.send(cmd).await.is_ok());
            venue_sends(&mut venue, Some(&id)).await;
            pass(silence).await;
            let event = until_an_event(serving.as_mut(), &mut events).await;
            assert!(matches!(event, SessionEvent::Other(_)), "{event:?}");
            assert!(answer.try_recv().is_err(), "round {round}");
            // And the command is written afterwards.
            loop {
                assert!(poll_once(serving.as_mut()).await.is_pending());
                let Some(Ok(Ws::Binary(b))) = venue.next().await else {
                    panic!("round {round}: the link closed");
                };
                if decode_ws(&b).unwrap().client_msg_id.as_deref() == Some(id.as_str()) {
                    break;
                }
            }
        }
    }

    // S2: past the deadline no write goes ahead of the frame: none that has to wait loses a live link.
    #[tokio::test]
    async fn past_the_deadline_no_write_that_must_wait_loses_a_link_with_a_frame_there() {
        let silence = Duration::from_millis(50);
        for round in 0..30 {
            let (mut client, venue) = duplex(1024);
            // Full, and the venue never reads: no write of the client finishes.
            client.write_all(&[0; 1024]).await.unwrap();
            let (mut ws, mut venue) = pipe(client, venue, 1024).await;
            let (shared, mut events) = shared();
            // The probe, the heartbeat and a command are all due, each with a write.
            let cfg = SessionConfig {
                heartbeat_interval: silence,
                ..config(silence)
            };
            let (tx, mut rx) = mpsc::channel(1);
            let (mut pending, mut spots) = (HashMap::new(), Spots::new());
            let mut serving = pin!(serve(
                &mut ws,
                &mut rx,
                &mut pending,
                &mut spots,
                &shared,
                &cfg
            ));
            assert!(poll_once(serving.as_mut()).await.is_pending());
            assert!(tx.send(command("tb-1").0).await.is_ok());
            venue_sends(&mut venue, None).await;
            pass(silence).await;
            let event = until_an_event(serving.as_mut(), &mut events).await;
            assert!(
                matches!(event, SessionEvent::Other(_)),
                "round {round}: {event:?}"
            );
        }
    }

    fn shared() -> (Shared, broadcast::Receiver<SessionEvent>) {
        let (events, received) = broadcast::channel(256);
        let shared = Shared {
            state: watch::channel(ConnState::Connected).0,
            events,
            feeds: Mutex::new(Vec::new()),
            entry: Mutex::new(None),
            #[cfg(feature = "fault-switches")]
            fault: Arc::new(crate::fault::Faults::new(
                crate::fault::FaultConfig::parse(None, None).0,
                1,
            )),
        };
        (shared, received)
    }

    fn config(silence_timeout: Duration) -> SessionConfig {
        SessionConfig {
            silence_timeout,
            heartbeat_interval: Duration::from_secs(3600),
            ..SessionConfig::new("", 1)
        }
    }

    async fn venue_sends<S: AsyncRead + AsyncWrite + Unpin>(
        venue: &mut WebSocketStream<S>,
        id: Option<&str>,
    ) {
        let m = wrap(
            P::ProtoOaVersionRes as u32,
            &ProtoOaVersionRes::default(),
            id.map(str::to_string),
        );
        venue.send(Ws::Binary(encode_ws(&m).into())).await.unwrap();
    }

    /// Lets `time` and some more go by with nothing polled, then lets the runtime see its sockets and timers.
    async fn pass(time: Duration) {
        std::thread::sleep(time + Duration::from_millis(10));
        yield_now().await;
    }

    async fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        let mut future = future;
        poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
    }

    // S2: a frame that is there when the silence deadline passes is read; silence alone still ends the link.
    #[tokio::test]
    async fn frame_already_there_wins_over_the_silence_deadline() {
        let silence = Duration::from_millis(50);
        let (mut ws, mut venue) = link().await;
        let (shared, mut events) = shared();
        let cfg = config(silence);
        let (_tx, mut rx) = mpsc::channel(1);
        let (mut pending, mut spots) = (HashMap::new(), Spots::new());
        let mut serving = pin!(serve(
            &mut ws,
            &mut rx,
            &mut pending,
            &mut spots,
            &shared,
            &cfg
        ));
        assert!(poll_once(serving.as_mut()).await.is_pending());
        // A random choice between the two would pass all the rounds about once in 2^30 runs.
        for round in 0..30 {
            venue_sends(&mut venue, None).await;
            pass(silence).await;
            let event = until_an_event(serving.as_mut(), &mut events).await;
            assert!(
                matches!(event, SessionEvent::Other(_)),
                "round {round}: {event:?}"
            );
        }
        pass(silence).await;
        // With nothing there, the loop gives the sockets one turn and ends.
        let mut ended = poll_once(serving.as_mut()).await;
        if ended.is_pending() {
            yield_now().await;
            ended = poll_once(serving.as_mut()).await;
        }
        assert!(matches!(ended, Poll::Ready(End::Lost)));
    }

    /// The next frame of the venue's side that is not a heartbeat, which is what the client has sent.
    async fn venue_receives<S: AsyncRead + AsyncWrite + Unpin>(
        venue: &mut WebSocketStream<S>,
    ) -> Ws {
        timeout(Duration::from_secs(2), venue.next())
            .await
            .expect("the venue received nothing")
            .unwrap()
            .unwrap()
    }

    fn is_probe(frame: &Ws) -> bool {
        matches!(frame, Ws::Binary(b)
            if decode_ws(b).is_ok_and(|m| m.payload_type == P::ProtoOaVersionReq as u32))
    }

    // S2: a ping that is there when the deadline passes is a frame like any other: the silence and its probe
    // start again from it. The loop comes upon the ping in its `select!` or past the deadline, at random, so
    // twenty links go in step: all of them take the same one of the two about once in 500,000 runs.
    #[tokio::test]
    async fn ping_already_there_keeps_the_link_and_restarts_the_silence() {
        // Every check before a deadline has half of this to spare.
        let silence = Duration::from_secs(1);
        let mut links = Vec::new();
        for _ in 0..20 {
            let (client, venue) = duplex(1 << 20);
            let (mut ws, venue) = pipe(client, venue, 128 << 10).await;
            let (tx, mut rx) = mpsc::channel(1);
            let (shared, _events) = shared();
            let cfg = config(silence);
            let serving = Box::pin(async move {
                let _tx = tx;
                let (mut pending, mut spots) = (HashMap::new(), Spots::new());
                serve(&mut ws, &mut rx, &mut pending, &mut spots, &shared, &cfg).await
            });
            links.push((serving, venue));
        }
        for (serving, _) in &mut links {
            assert!(poll_once(serving.as_mut()).await.is_pending());
        }
        pass(silence / 2).await;
        for (serving, venue) in &mut links {
            assert!(poll_once(serving.as_mut()).await.is_pending());
            assert!(is_probe(&venue_receives(venue).await), "no probe");
            venue.send(Ws::Ping(Vec::new().into())).await.unwrap();
        }
        // Past the deadline, the ping there.
        pass(silence / 2).await;
        for (link, (serving, venue)) in links.iter_mut().enumerate() {
            for _ in 0..3 {
                assert!(
                    poll_once(serving.as_mut()).await.is_pending(),
                    "link {link}: lost with a ping there"
                );
                yield_now().await;
            }
            // Its answer shows that the ping was read.
            let frame = venue_receives(venue).await;
            assert!(matches!(frame, Ws::Pong(_)), "link {link}: {frame:?}");
        }
        // Within a timeout counted from the ping, past its half.
        pass(silence / 2).await;
        for (link, (serving, venue)) in links.iter_mut().enumerate() {
            assert!(
                poll_once(serving.as_mut()).await.is_pending(),
                "link {link}: the silence did not count from the ping"
            );
            assert!(
                is_probe(&venue_receives(venue).await),
                "link {link}: no probe after the ping"
            );
        }
        // Silence after it still ends the link.
        pass(silence / 2).await;
        for (link, (serving, _)) in links.iter_mut().enumerate() {
            let mut ended = poll_once(serving.as_mut()).await;
            if ended.is_pending() {
                yield_now().await;
                ended = poll_once(serving.as_mut()).await;
            }
            assert!(matches!(ended, Poll::Ready(End::Lost)), "link {link}");
        }
    }

    // S2: frames that keep coming do not keep the other branches waiting.
    #[tokio::test]
    async fn flood_of_frames_does_not_keep_a_request_waiting() {
        let (mut ws, mut venue) = link().await;
        for _ in 0..100 {
            venue_sends(&mut venue, None).await;
        }
        // The answer to the request is the last of the flood: it is matched only if the request was taken first.
        venue_sends(&mut venue, Some("tb-1")).await;
        pass(Duration::ZERO).await;
        let (shared, _events) = shared();
        let cfg = config(Duration::from_secs(30));
        let (tx, mut rx) = mpsc::channel(1);
        let (reply, answer) = oneshot::channel();
        let cmd = Cmd {
            id: "tb-1".into(),
            msg: wrap(
                P::ProtoOaVersionReq as u32,
                &ProtoOaVersionReq::default(),
                Some("tb-1".into()),
            ),
            reply,
            effect: Effect::None,
        };
        assert!(tx.send(cmd).await.is_ok());
        let (mut pending, mut spots) = (HashMap::new(), Spots::new());
        tokio::select! {
            _ = serve(&mut ws, &mut rx, &mut pending, &mut spots, &shared, &cfg) => {
                panic!("the link ended")
            }
            r = timeout(Duration::from_secs(2), answer) => {
                r.expect("the request waited for the whole flood").unwrap().unwrap();
            }
        }
    }
}
