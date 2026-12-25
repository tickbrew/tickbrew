use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Empty, Full};
use hyper::{Request, body::Bytes};
use hyper_util::rt::TokioIo;
use tokio::{
    net::TcpStream,
    time::{Instant, timeout_at},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{Error as WsError, Message, client::IntoClientRequest, error::ProtocolError},
};

use crate::{
    ClientError, HttpReply, MessageStream, PostError, Target, Transport,
    frame::{Decoder, Frame, check_selected, subprotocol_header},
    path::check_token,
};

/// The native transport: hyper 1 over a tokio TCP stream for `get`, tokio-tungstenite for `open`. Plain `http://`
/// only. Both are the CLI's choices.
///
/// The Gateway sends no pings to a watcher, so a watch pings a stream that has been silent for `ping_after` and takes
/// one with no frame at all for `silence_limit` as dropped. Only the time spent waiting for a frame counts. A
/// `ping_after` above half of `silence_limit` counts as that half.
#[derive(Debug, Clone, Copy)]
pub struct TokioTransport {
    pub ping_after: Duration,
    pub silence_limit: Duration,
}

impl Default for TokioTransport {
    fn default() -> Self {
        Self {
            ping_after: Duration::from_secs(5),
            silence_limit: Duration::from_secs(15),
        }
    }
}

impl Transport for TokioTransport {
    type Stream = TokioStream;

    async fn get(&self, target: &Target<'_>) -> Result<HttpReply, ClientError> {
        check_token(target.token)?;
        let stream = TcpStream::connect(target.authority)
            .await
            .map_err(|e| ClientError::Connect(format!("{}: {e}", target.authority)))?;
        let lost = |e: hyper::Error| {
            ClientError::Transport(format!("no complete reply from {}: {e}", target.authority))
        };
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(lost)?;
        tokio::spawn(connection);
        let request = Request::builder()
            .method("GET")
            .uri(target.path)
            .header("Host", target.authority)
            .header("Accept", "application/json")
            .header("Connection", "close")
            .header("Authorization", format!("Bearer {}", target.token))
            .body(Empty::<Bytes>::new())
            .map_err(|e| ClientError::InvalidPath(e.to_string()))?;
        let response = sender.send_request(request).await.map_err(lost)?;
        let status = response.status().as_u16();
        let body = response.into_body().collect().await.map_err(lost)?;
        Ok(HttpReply {
            status,
            body: body.to_bytes().to_vec(),
        })
    }

    async fn post(
        &self,
        target: &Target<'_>,
        body: Vec<u8>,
        limit: Duration,
    ) -> Result<HttpReply, PostError> {
        let deadline = Instant::now() + limit;
        // Everything that can be wrong with the request is found before anything is connected.
        check_token(target.token).map_err(PostError::NotSent)?;
        let request = Request::builder()
            .method("POST")
            .uri(target.path)
            .header("Host", target.authority)
            .header("Accept", "application/json")
            .header("Content-Type", "application/json")
            .header("Connection", "close")
            .header("Authorization", format!("Bearer {}", target.token))
            .body(Full::new(Bytes::from(body)))
            .map_err(|e| PostError::NotSent(ClientError::InvalidPath(e.to_string())))?;
        let connect = TcpStream::connect(target.authority);
        let stream = timeout_at(deadline, connect)
            .await
            .map_err(|_| PostError::NotSent(ClientError::Timeout))?
            .map_err(|e| {
                PostError::NotSent(ClientError::Connect(format!("{}: {e}", target.authority)))
            })?;
        // From here on the request may have left: every failure is `Lost`.
        let lost = |e: hyper::Error| {
            PostError::Lost(ClientError::Transport(format!(
                "no complete reply from {}: {e}",
                target.authority
            )))
        };
        let exchange = async {
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(lost)?;
            tokio::spawn(connection);
            let response = sender.send_request(request).await.map_err(lost)?;
            let status = response.status().as_u16();
            let body = response.into_body().collect().await.map_err(lost)?;
            Ok(HttpReply {
                status,
                body: body.to_bytes().to_vec(),
            })
        };
        timeout_at(deadline, exchange)
            .await
            .map_err(|_| PostError::Lost(ClientError::Timeout))?
    }

    async fn open(&self, target: &Target<'_>) -> Result<TokioStream, ClientError> {
        check_token(target.token)?;
        let url = format!("ws://{}{}", target.authority, target.path);
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|e| ClientError::InvalidPath(e.to_string()))?;
        let protocols = subprotocol_header(target.token);
        request.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            protocols.parse().map_err(|_| ClientError::InvalidToken)?,
        );
        let tcp = TcpStream::connect(target.authority)
            .await
            .map_err(|e| ClientError::Connect(format!("{}: {e}", target.authority)))?;
        match tokio_tungstenite::client_async(request, MaybeTlsStream::Plain(tcp)).await {
            Ok((socket, response)) => {
                check_selected(
                    response
                        .headers()
                        .get("Sec-WebSocket-Protocol")
                        .and_then(|v| v.to_str().ok()),
                )?;
                Ok(TokioStream {
                    socket,
                    decoder: Decoder::default(),
                    liveness: *self,
                    quiet_since: None,
                    pinged: false,
                })
            }
            Err(WsError::Http(response)) => {
                let body = response.body().clone().unwrap_or_default();
                Err(ClientError::from_status(response.status().as_u16(), &body))
            }
            // The library itself refuses a reply that selects no offered subprotocol.
            Err(WsError::Protocol(ProtocolError::SecWebSocketSubProtocolError(_))) => {
                Err(ClientError::SubprotocolNotSelected)
            }
            Err(e) => Err(ClientError::Transport(e.to_string())),
        }
    }
}

/// One open watch of the native transport.
pub struct TokioStream {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    decoder: Decoder,
    liveness: TokioTransport,
    /// Kept across calls, so that a caller who cancels `next_text` does not restart the silence.
    quiet_since: Option<Instant>,
    pinged: bool,
}

impl TokioStream {
    /// The next message of the socket, pinging a silent one. `Err` when nothing at all arrived in time.
    async fn frame(&mut self) -> Result<Option<Result<Message, WsError>>, ClientError> {
        let TokioTransport {
            ping_after,
            silence_limit,
        } = self.liveness;
        // A ping needs time for its pong.
        let ping_after = ping_after.min(silence_limit / 2);
        let since = *self.quiet_since.get_or_insert_with(Instant::now);
        let dead = || ClientError::Transport(format!("no frame for {silence_limit:?}"));
        loop {
            let wait = if self.pinged {
                silence_limit
            } else {
                ping_after
            };
            if let Ok(message) = timeout_at(since + wait, self.socket.next()).await {
                self.quiet_since = None;
                self.pinged = false;
                return Ok(message);
            }
            if self.pinged {
                return Err(dead());
            }
            let ping = self.socket.send(Message::Ping(Bytes::new()));
            timeout_at(since + silence_limit, ping)
                .await
                .map_err(|_| dead())?
                .map_err(|e| ClientError::Transport(e.to_string()))?;
            // Marked only once it is written: a caller who drops this call in the write gets a second ping.
            self.pinged = true;
        }
    }
}

impl MessageStream for TokioStream {
    async fn next_text(&mut self) -> Result<Option<String>, ClientError> {
        loop {
            // A close frame was seen: every later call is `Ok(None)`.
            if self.decoder.is_done() {
                return Ok(None);
            }
            let frame = match self.frame().await? {
                Some(Ok(Message::Text(text))) => Frame::Text(text.as_str().to_owned()),
                Some(Ok(Message::Close(None))) => Frame::CloseWithoutStatus,
                Some(Ok(Message::Close(Some(frame)))) => Frame::Close {
                    code: u16::from(frame.code),
                    reason: frame.reason.as_str().to_owned(),
                },
                Some(Ok(_)) => Frame::Skip,
                Some(Err(e)) => return Err(ClientError::Transport(e.to_string())),
                None => Frame::Ended,
            };
            if let Some(result) = self.decoder.accept(frame) {
                return result;
            }
        }
    }
}
