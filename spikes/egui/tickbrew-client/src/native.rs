use futures_util::StreamExt;
use http_body_util::{BodyExt, Empty};
use hyper::{Request, body::Bytes};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{Error as WsError, Message, client::IntoClientRequest, error::ProtocolError},
};

use crate::{ClientError, HttpReply, MessageStream, Target, Transport, path::check_token};

const SUBPROTOCOL: &str = "tickbrew.v1";

/// The native transport: hyper 1 over a tokio TCP stream for `get`, tokio-tungstenite for `open`. Plain `http://`
/// only. Both are the CLI's choices.
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioTransport;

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

    async fn open(&self, target: &Target<'_>) -> Result<TokioStream, ClientError> {
        check_token(target.token)?;
        let url = format!("ws://{}{}", target.authority, target.path);
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|e| ClientError::InvalidPath(e.to_string()))?;
        let protocols = format!("{SUBPROTOCOL}, bearer.{}", target.token);
        request.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            protocols.parse().map_err(|_| ClientError::InvalidToken)?,
        );
        let tcp = TcpStream::connect(target.authority)
            .await
            .map_err(|e| ClientError::Connect(format!("{}: {e}", target.authority)))?;
        match tokio_tungstenite::client_async(request, MaybeTlsStream::Plain(tcp)).await {
            Ok((socket, response)) => {
                let selected = response
                    .headers()
                    .get("Sec-WebSocket-Protocol")
                    .and_then(|v| v.to_str().ok());
                if selected != Some(SUBPROTOCOL) {
                    return Err(ClientError::SubprotocolNotSelected);
                }
                Ok(TokioStream {
                    socket,
                    done: false,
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
    /// A close frame was seen: every later call is `Ok(None)`.
    done: bool,
}

impl MessageStream for TokioStream {
    async fn next_text(&mut self) -> Result<Option<String>, ClientError> {
        if self.done {
            return Ok(None);
        }
        loop {
            match self.socket.next().await {
                Some(Ok(Message::Text(text))) => return Ok(Some(text.as_str().to_owned())),
                Some(Ok(Message::Close(frame))) => {
                    self.done = true;
                    let Some(frame) = frame else { return Ok(None) };
                    return match ClientError::from_close(
                        u16::from(frame.code),
                        frame.reason.as_str(),
                    ) {
                        None => Ok(None),
                        Some(error) => Err(error),
                    };
                }
                Some(Ok(_)) => continue,
                Some(Err(e)) => return Err(ClientError::Transport(e.to_string())),
                None => {
                    return Err(ClientError::Transport(
                        "the stream ended without a close frame".into(),
                    ));
                }
            }
        }
    }
}
