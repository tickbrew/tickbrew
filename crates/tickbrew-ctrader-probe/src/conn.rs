//! One WebSocket connection: `ProtoMessage` per binary message, heartbeat, `clientMsgId`
//! correlation, JSON-line output and unknown-outcome reporting. Requests are never resent.

use std::collections::HashMap;
use std::io::Write;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use prost::Message;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tickbrew_ctrader::convert;
use tickbrew_ctrader::framing::{decode_ws, encode_ws, wrap};
use tickbrew_ctrader::pb::*;
use tokio::net::TcpStream;
use tokio::time::{Instant, Interval, interval_at, sleep_until};
use tokio_tungstenite::tungstenite::Message as Ws;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::ProbeError;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// What an incoming non-correlated message turned out to be.
#[expect(
    clippy::large_enum_variant,
    reason = "probe-only value used outside this file; boxing would ripple to its callers"
)]
pub enum Seen {
    Execution(ProtoOaExecutionEvent),
    OrderError(ProtoOaOrderErrorEvent),
    Other,
}

/// How the probe recognizes the events of its own order request.
#[derive(Default, Clone, Copy)]
pub struct Own<'a> {
    pub client_order_id: Option<&'a str>,
    pub order_id: Option<i64>,
}

/// How the stop-case flow recognizes the events answering one request.
#[derive(Default, Clone, Copy)]
pub struct Ids<'a> {
    pub client_order_id: Option<&'a str>,
    pub order_id: Option<i64>,
    pub position_id: Option<i64>,
}

/// One answer event that belongs to a request.
#[expect(
    clippy::large_enum_variant,
    reason = "probe-only value used outside this file; boxing would ripple to its callers"
)]
pub enum Got {
    Exec(ProtoOaExecutionEvent),
    Err(ProtoOaOrderErrorEvent),
}

/// Outcome of waiting for an execution event.
#[expect(
    clippy::large_enum_variant,
    reason = "probe-only value used outside this file; boxing would ripple to its callers"
)]
pub enum Exec {
    Got(ProtoOaExecutionEvent),
    Unknown,
    Failed,
}

pub struct Conn<'a> {
    ws: Socket,
    out: &'a mut dyn Write,
    pub timeout: Duration,
    hb: Interval,
    next_id: u64,
    /// Display digits per symbol id, used to format that symbol's prices.
    pub digits: HashMap<i64, u32>,
    /// The probed symbol; only its spots feed `bid` and `ask`.
    pub symbol_id: Option<i64>,
    /// Latest bid and ask of the probed symbol, tracked independently (spots may be one-sided).
    pub bid: Option<Decimal>,
    pub ask: Option<Decimal>,
    /// Requests whose outcome stayed unknown.
    pub unknown: usize,
}

pub fn payload<M: Message + Default>(m: &ProtoMessage) -> Result<M, ProbeError> {
    M::decode(m.payload.as_deref().unwrap_or_default())
        .map_err(|e| ProbeError::Protocol(format!("undecodable payload {}: {e}", m.payload_type)))
}

fn is_token_error(code: &str) -> bool {
    let c = code.to_ascii_uppercase();
    c.contains("TOKEN") || c == "CH_ACCESS_TOKEN_INVALID"
}

impl<'a> Conn<'a> {
    pub async fn connect(
        url: &str,
        out: &'a mut dyn Write,
        timeout: Duration,
        heartbeat: Duration,
    ) -> Result<Self, ProbeError> {
        // A second install fails harmlessly: some provider is already in place.
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let _ = provider.install_default();
        let (ws, _) = tokio::time::timeout(timeout, connect_async(url))
            .await
            .map_err(|_| ProbeError::Connect("timed out".into()))?
            .map_err(|e| ProbeError::Connect(e.to_string()))?;
        Ok(Self {
            ws,
            out,
            timeout,
            hb: interval_at(Instant::now() + heartbeat, heartbeat),
            next_id: 1,
            digits: HashMap::new(),
            symbol_id: None,
            bid: None,
            ask: None,
            unknown: 0,
        })
    }

    pub fn emit(&mut self, v: Value) -> Result<(), ProbeError> {
        writeln!(self.out, "{v}")
            .and_then(|()| self.out.flush())
            .map_err(|e| ProbeError::Output(e.kind()))
    }

    async fn send_msg(&mut self, m: &ProtoMessage) -> Result<(), ProbeError> {
        self.ws
            .send(Ws::Binary(encode_ws(m).into()))
            .await
            .map_err(|_| ProbeError::Closed)
    }

    /// Receives the next message, sending heartbeats meanwhile; `None` at `deadline`.
    pub async fn recv(&mut self, deadline: Instant) -> Result<Option<ProtoMessage>, ProbeError> {
        loop {
            tokio::select! {
                () = sleep_until(deadline) => return Ok(None),
                _ = self.hb.tick() => {
                    let hb = wrap(ProtoPayloadType::HeartbeatEvent as u32, &ProtoHeartbeatEvent::default(), None);
                    self.send_msg(&hb).await?;
                }
                next = self.ws.next() => match next {
                    Some(Ok(Ws::Binary(b))) => {
                        return decode_ws(&b).map(Some).map_err(|e| ProbeError::Protocol(e.to_string()));
                    }
                    Some(Ok(Ws::Close(_))) | None => return Err(ProbeError::Closed),
                    Some(Ok(_)) => {}
                    Some(Err(_)) => return Err(ProbeError::Closed),
                },
            }
        }
    }

    /// Handles errors and events; everything else is reported as `Seen::Other`.
    pub fn on_message(&mut self, m: &ProtoMessage) -> Result<Seen, ProbeError> {
        use ProtoOaPayloadType as P;
        let t = m.payload_type;
        let remote = |code: String, description: Option<String>| {
            if is_token_error(&code) {
                ProbeError::TokenInvalidated(code)
            } else {
                ProbeError::Remote {
                    code,
                    description: description.unwrap_or_default(),
                }
            }
        };
        if t == ProtoPayloadType::ErrorRes as u32 {
            let e: ProtoErrorRes = payload(m)?;
            return Err(remote(e.error_code, e.description));
        }
        if t == P::ProtoOaErrorRes as u32 {
            let e: ProtoOaErrorRes = payload(m)?;
            return Err(remote(e.error_code, e.description));
        }
        if t == P::ProtoOaAccountsTokenInvalidatedEvent as u32 {
            let e: ProtoOaAccountsTokenInvalidatedEvent = payload(m)?;
            return Err(ProbeError::TokenInvalidated(
                e.reason.unwrap_or_else(|| "token invalidated".into()),
            ));
        }
        if t == P::ProtoOaSpotEvent as u32 {
            let e: ProtoOaSpotEvent = payload(m)?;
            let d = self.digits.get(&e.symbol_id).copied();
            let px = |v: Option<u64>| {
                let (v, d) = (i64::try_from(v?).ok()?, d?);
                convert::price_from_e5(v, d)
            };
            let (bid, ask) = (px(e.bid), px(e.ask));
            if self.symbol_id == Some(e.symbol_id) {
                self.bid = bid.or(self.bid);
                self.ask = ask.or(self.ask);
            }
            let ts = e.timestamp.and_then(convert::ms_to_ns);
            self.emit(
                json!({"event":"spot","symbolId":e.symbol_id,"bid":bid.map(|d| d.to_string()),
                "ask":ask.map(|d| d.to_string()),"ts_ns":ts}),
            )?;
            return Ok(Seen::Other);
        }
        if t == P::ProtoOaExecutionEvent as u32 {
            let e: ProtoOaExecutionEvent = payload(m)?;
            let d = e
                .order
                .as_ref()
                .and_then(|o| self.digits.get(&o.trade_data.symbol_id).copied());
            let name = ProtoOaExecutionType::try_from(e.execution_type)
                .map_or("UNKNOWN", |x| x.as_str_name());
            let price = e
                .order
                .as_ref()
                .and_then(|o| o.limit_price)
                .and_then(|p| convert::price_from_f64(p, d?));
            self.emit(json!({"event":"execution","executionType":name,
                "orderId":e.order.as_ref().map(|o| o.order_id),
                "clientOrderId":e.order.as_ref().and_then(|o| o.client_order_id.clone()),
                "limitPrice":price.map(|p| p.to_string()),
                "positionId":e.position.as_ref().map(|p| p.position_id),
                "dealId":e.deal.as_ref().map(|x| x.deal_id),"errorCode":e.error_code}))?;
            return Ok(Seen::Execution(e));
        }
        if t == P::ProtoOaOrderErrorEvent as u32 {
            let e: ProtoOaOrderErrorEvent = payload(m)?;
            self.emit(
                json!({"event":"order_error","errorCode":e.error_code,"orderId":e.order_id,
                "description":e.description}),
            )?;
            return Ok(Seen::OrderError(e));
        }
        Ok(Seen::Other)
    }

    fn unknown_outcome(&mut self, name: &str, id: &str) -> Result<(), ProbeError> {
        self.unknown += 1;
        self.emit(json!({"event":"unknown","request":name,"clientMsgId":id,"timeout_ms":self.timeout.as_millis() as u64}))
    }

    async fn send_request<M: Message>(
        &mut self,
        ptype: u32,
        msg: &M,
    ) -> Result<String, ProbeError> {
        let id = format!("probe-{}", self.next_id);
        self.next_id += 1;
        self.send_msg(&wrap(ptype, msg, Some(id.clone()))).await?;
        Ok(id)
    }

    /// Sends one request and waits for the response carrying its `clientMsgId`. On timeout the
    /// outcome is reported as `unknown` and `Ok(None)` is returned; the request is never resent.
    pub async fn request<M: Message>(
        &mut self,
        name: &str,
        ptype: u32,
        expect: u32,
        msg: &M,
    ) -> Result<Option<ProtoMessage>, ProbeError> {
        let id = self.send_request(ptype, msg).await?;
        let deadline = Instant::now() + self.timeout;
        while let Some(m) = self.recv(deadline).await? {
            if m.client_msg_id.as_deref() == Some(id.as_str()) {
                self.on_message(&m)?;
                if m.payload_type != expect {
                    return Err(ProbeError::Protocol(format!(
                        "{name}: expected payload type {expect}, got {}",
                        m.payload_type
                    )));
                }
                return Ok(Some(m));
            }
            self.on_message(&m)?;
        }
        self.unknown_outcome(name, &id)?;
        Ok(None)
    }

    /// Sends an order request (no synchronous reply) and waits for the execution event `want`
    /// that belongs to this request (`own`, or the echoed `clientMsgId`). Other events are
    /// emitted but never resolve the wait.
    pub async fn order<M: Message>(
        &mut self,
        name: &str,
        ptype: u32,
        msg: &M,
        want: ProtoOaExecutionType,
        own: Own<'_>,
    ) -> Result<Exec, ProbeError> {
        let id = self.send_request(ptype, msg).await?;
        self.emit(json!({"event":"request","request":name,"clientMsgId":id}))?;
        let deadline = Instant::now() + self.timeout;
        while let Some(m) = self.recv(deadline).await? {
            let echoed = m.client_msg_id.as_deref() == Some(id.as_str());
            let mine = |oid: Option<i64>, cid: Option<&str>| {
                echoed
                    || (own.order_id.is_some() && oid == own.order_id)
                    || (own.client_order_id.is_some() && cid == own.client_order_id)
            };
            match self.on_message(&m)? {
                Seen::Execution(e) => {
                    let o = e.order.as_ref();
                    if !mine(
                        o.map(|o| o.order_id),
                        o.and_then(|o| o.client_order_id.as_deref()),
                    ) {
                        continue;
                    }
                    if e.execution_type == want as i32 {
                        return Ok(Exec::Got(e));
                    }
                    if matches!(
                        ProtoOaExecutionType::try_from(e.execution_type),
                        Ok(ProtoOaExecutionType::OrderRejected
                            | ProtoOaExecutionType::OrderCancelRejected
                            | ProtoOaExecutionType::OrderExpired)
                    ) {
                        return Ok(Exec::Failed);
                    }
                }
                Seen::OrderError(e) if mine(e.order_id, None) => return Ok(Exec::Failed),
                _ => {}
            }
        }
        self.unknown_outcome(name, &id)?;
        Ok(Exec::Unknown)
    }

    /// Sends an order-type request and collects every event that answers it (echoed
    /// `clientMsgId`, or matching `ids`). Returns `None` when nothing arrives before the timeout
    /// (reported as unknown, never resent). Anything but `ORDER_ACCEPTED` ends the wait unless
    /// `linger`; the first answer is followed by a short settle window (a quarter of the
    /// timeout) for follow-up events such as a fill.
    pub async fn exchange<M: Message>(
        &mut self,
        name: &str,
        ptype: u32,
        msg: &M,
        ids: Ids<'_>,
        linger: bool,
    ) -> Result<Option<Vec<Got>>, ProbeError> {
        let id = self.send_request(ptype, msg).await?;
        let deadline = Instant::now() + self.timeout;
        let mut settle: Option<Instant> = None;
        let mut got = Vec::new();
        while let Some(m) = self.recv(settle.unwrap_or(deadline)).await? {
            let echoed = m.client_msg_id.as_deref() == Some(id.as_str());
            let is_mine = |oid: Option<i64>, cid: Option<&str>, pid: Option<i64>| {
                echoed
                    || (ids.order_id.is_some() && oid == ids.order_id)
                    || (ids.client_order_id.is_some() && cid == ids.client_order_id)
                    || (ids.position_id.is_some() && pid == ids.position_id)
            };
            let mine = match self.on_message(&m)? {
                Seen::Execution(e) => {
                    let o = e.order.as_ref();
                    let ok = is_mine(
                        o.map(|o| o.order_id),
                        o.and_then(|o| o.client_order_id.as_deref()),
                        e.position.as_ref().map(|p| p.position_id),
                    );
                    let done = e.execution_type != ProtoOaExecutionType::OrderAccepted as i32;
                    ok.then_some((Got::Exec(e), done))
                }
                Seen::OrderError(e) => {
                    let ok = is_mine(e.order_id, None, e.position_id);
                    ok.then_some((Got::Err(e), true))
                }
                Seen::Other => None,
            };
            if let Some((g, terminal)) = mine {
                got.push(g);
                if terminal && !linger {
                    break;
                }
                settle.get_or_insert(Instant::now() + self.timeout / 4);
            }
        }
        if got.is_empty() {
            self.unknown_outcome(name, &id)?;
            return Ok(None);
        }
        Ok(Some(got))
    }

    /// Handles incoming events for `window` (spots, executions).
    pub async fn watch(&mut self, window: Duration) -> Result<(), ProbeError> {
        let deadline = Instant::now() + window;
        while let Some(m) = self.recv(deadline).await? {
            self.on_message(&m)?;
        }
        Ok(())
    }
}
