use std::{fmt, time::Duration};

use crate::ClientError;

/// What a transport needs to reach one namespace object.
#[derive(Clone, Copy)]
pub struct Target<'a> {
    /// `host:port`.
    pub authority: &'a str,
    /// The request path and query, starting with `/v1/ns/`.
    pub path: &'a str,
    /// The bearer token, already validated as RFC 7230 `tchar`s.
    pub token: &'a str,
}

impl fmt::Debug for Target<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Target")
            .field("authority", &self.authority)
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// A complete HTTP reply.
#[derive(Debug, Clone)]
pub struct HttpReply {
    pub status: u16,
    pub body: Vec<u8>,
}

/// Why a `POST` produced no reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PostError {
    /// It failed before any byte of the request was written: the Gateway received nothing.
    NotSent(ClientError),
    /// The request may have reached the Gateway. Whenever it is in doubt, this one.
    Lost(ClientError),
}

/// The HTTP-read, WebSocket-watch and single-`POST` abstraction. An implementation sends `Authorization: Bearer <token>` on `get`,
/// and on `open` the subprotocols `tickbrew.v1, bearer.<token>`; it fails with `SubprotocolNotSelected` unless the
/// server selected `tickbrew.v1`, and maps a refused handshake with `ClientError::from_status`. It offers no way to
/// send a WebSocket message.
pub trait Transport {
    type Stream: MessageStream;

    /// `GET target.path`.
    fn get(
        &self,
        target: &Target<'_>,
    ) -> impl Future<Output = Result<HttpReply, ClientError>> + Send;

    /// Opens the WebSocket on `target.path`.
    fn open(
        &self,
        target: &Target<'_>,
    ) -> impl Future<Output = Result<Self::Stream, ClientError>> + Send;

    /// `POST target.path` with a JSON `body`, sent once: never retried and never redirected. `limit` bounds the
    /// whole exchange, the connection included. A transport that does not implement it cannot send one.
    fn post(
        &self,
        _target: &Target<'_>,
        _body: Vec<u8>,
        _limit: Duration,
    ) -> impl Future<Output = Result<HttpReply, PostError>> + Send {
        std::future::ready(Err(PostError::NotSent(ClientError::Transport(
            "this transport cannot send a POST".to_owned(),
        ))))
    }
}

/// The text frames of one open watch.
pub trait MessageStream: Send {
    /// The next text frame; `Ok(None)` after a normal close; an abnormal close is a typed `Err`
    /// (`ClientError::from_close`), and a stream that ends without a close is `ClientError::Transport`.
    fn next_text(&mut self) -> impl Future<Output = Result<Option<String>, ClientError>> + Send;
}
