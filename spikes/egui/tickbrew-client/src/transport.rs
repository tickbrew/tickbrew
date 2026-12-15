use crate::ClientError;

/// What a transport needs to reach one namespace object.
#[derive(Debug, Clone, Copy)]
pub struct Target<'a> {
    /// `host:port`.
    pub authority: &'a str,
    /// The request path and query, starting with `/v1/ns/`.
    pub path: &'a str,
    /// The bearer token, already validated as RFC 7230 `tchar`s.
    pub token: &'a str,
}

/// A complete HTTP reply.
#[derive(Debug, Clone)]
pub struct HttpReply {
    pub status: u16,
    pub body: Vec<u8>,
}

/// The HTTP-read + WebSocket-watch abstraction. An implementation sends `Authorization: Bearer <token>` on `get`,
/// and on `open` the subprotocols `tickbrew.v1, bearer.<token>`; it fails with `SubprotocolNotSelected` unless the
/// server selected `tickbrew.v1`, and maps a refused handshake with `ClientError::from_status`. It offers no way to
/// send a POST or a WebSocket message.
pub trait Transport {
    type Stream: MessageStream;

    /// `GET target.path`.
    async fn get(&self, target: &Target<'_>) -> Result<HttpReply, ClientError>;

    /// Opens the WebSocket on `target.path`.
    async fn open(&self, target: &Target<'_>) -> Result<Self::Stream, ClientError>;
}

/// The text frames of one open watch.
pub trait MessageStream {
    /// The next text frame; `Ok(None)` after a normal close; an abnormal close is a typed `Err`
    /// (`ClientError::from_close`), and a stream that ends without a close is `ClientError::Transport`.
    async fn next_text(&mut self) -> Result<Option<String>, ClientError>;
}
