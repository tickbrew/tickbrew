use std::fmt;

/// The contract error body `{"error":{"code":"...","message":"..."}}`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ApiError {
    pub code: String,
    pub message: String,
}

impl ApiError {
    /// Parses a contract error body; a body that is not one yields an empty error carrying the raw text.
    pub fn from_body(body: &[u8]) -> Self {
        let parsed = serde_json::from_slice::<serde_json::Value>(body).ok();
        let field = |name: &str| {
            parsed
                .as_ref()
                .and_then(|v| v["error"][name].as_str())
                .map(str::to_owned)
        };
        match (field("code"), field("message")) {
            (None, None) => Self {
                code: String::new(),
                message: String::from_utf8_lossy(body).trim().to_owned(),
            },
            (code, message) => Self {
                code: code.unwrap_or_default(),
                message: message.unwrap_or_default(),
            },
        }
    }
}

/// Everything a `read` or a `watch` can fail with. [`crate::Client`] retries nothing; [`crate::follow`] watches again
/// where asking again can change the answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientError {
    /// The server URL is not a plain `http://host[:port]` (TLS is not supported in v1).
    InvalidServer(String),
    /// The token cannot be sent as a header value and a subprotocol (RFC 7230 `tchar` only).
    InvalidToken,
    /// The namespace path is empty or malformed.
    InvalidPath(String),
    /// The TCP connection could not be established.
    Connect(String),
    /// The connection failed after it was established, or the stream ended without a close.
    Transport(String),
    /// `401` `unauthenticated`.
    Unauthenticated(ApiError),
    /// `403` `forbidden`.
    Forbidden(ApiError),
    /// `404` `not_found`.
    NotFound(ApiError),
    /// `503`: for the Gateway, `engine_unavailable`.
    Unavailable(ApiError),
    /// Any other non-success HTTP status.
    Http { status: u16, error: ApiError },
    /// The WebSocket handshake succeeded but the server did not select `tickbrew.v1`.
    SubprotocolNotSelected,
    /// WebSocket close `4403`: the grant was revoked.
    GrantRevoked,
    /// WebSocket close `4410`: the account was renamed. `path` is the new path from the final `closed` message
    /// (`None` if the server did not send one).
    Renamed { path: Option<String> },
    /// WebSocket close `1013` `lagged`: the raw watcher fell behind; it may watch again.
    Lagged,
    /// Any other abnormal WebSocket close.
    Closed { code: u16, reason: String },
    /// No answer to a `read` or to the opening of a watch in time.
    Timeout,
    /// A watched stream was closed normally by the server.
    ServerClosed,
    /// A body or frame was not the JSON the call expects.
    Decode(String),
}

impl ClientError {
    /// Maps an HTTP error status the way the CLI does (`401`, `403`, `404`, `503` are typed).
    pub fn from_status(status: u16, body: &[u8]) -> Self {
        let error = ApiError::from_body(body);
        match status {
            401 => Self::Unauthenticated(error),
            403 => Self::Forbidden(error),
            404 => Self::NotFound(error),
            503 => Self::Unavailable(error),
            _ => Self::Http { status, error },
        }
    }

    /// Maps a WebSocket close code; `None` for a normal close (1000, 1001 or no status), which is not an error.
    pub fn from_close(code: u16, reason: &str) -> Option<Self> {
        match code {
            1000 | 1001 | 1005 => None,
            4403 => Some(Self::GrantRevoked),
            4410 => Some(Self::Renamed { path: None }),
            1013 => Some(Self::Lagged),
            _ => Some(Self::Closed {
                code,
                reason: reason.to_owned(),
            }),
        }
    }
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let api = |f: &mut fmt::Formatter<'_>, what: &str, e: &ApiError| {
            write!(f, "{what}: {} {}", e.code, e.message)
        };
        match self {
            Self::InvalidServer(m) => write!(f, "invalid server URL: {m}"),
            Self::InvalidToken => write!(
                f,
                "the token cannot be sent (only RFC 7230 token characters)"
            ),
            Self::InvalidPath(m) => write!(f, "invalid path: {m}"),
            Self::Connect(m) => write!(f, "cannot connect: {m}"),
            Self::Transport(m) => write!(f, "transport failure: {m}"),
            Self::Unauthenticated(e) => api(f, "unauthenticated (401)", e),
            Self::Forbidden(e) => api(f, "forbidden (403)", e),
            Self::NotFound(e) => api(f, "not found (404)", e),
            Self::Unavailable(e) => api(f, "unavailable (503)", e),
            Self::Http { status, error } => api(f, &format!("HTTP {status}"), error),
            Self::SubprotocolNotSelected => {
                write!(f, "the server did not select the tickbrew.v1 subprotocol")
            }
            Self::GrantRevoked => write!(f, "the grant was revoked (4403)"),
            Self::Renamed { path: Some(p) } => {
                write!(f, "the account was renamed to {p} (4410)")
            }
            Self::Renamed { path: None } => write!(f, "the account was renamed (4410)"),
            Self::Lagged => write!(f, "the watcher lagged and was closed (1013)"),
            Self::Closed { code, reason } => write!(f, "closed with code {code}: {reason}"),
            Self::Timeout => write!(f, "no answer in time"),
            Self::ServerClosed => write!(f, "the server closed the watch"),
            Self::Decode(m) => write!(f, "unexpected JSON: {m}"),
        }
    }
}

impl std::error::Error for ClientError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_body_accepts_not_received_with_and_without_started_at() {
        let with_started_at = br#"{"error":{"code":"not_received","message":"command was not received","started_at":1735500000000000000}}"#;
        let parsed = ApiError::from_body(with_started_at);
        assert_eq!(
            parsed,
            ApiError {
                code: "not_received".into(),
                message: "command was not received".into(),
            }
        );
        assert_eq!(
            ClientError::from_status(404, with_started_at),
            ClientError::NotFound(parsed)
        );

        let without_started_at =
            br#"{"error":{"code":"not_received","message":"command was not received"}}"#;
        assert_eq!(
            ApiError::from_body(without_started_at),
            ApiError {
                code: "not_received".into(),
                message: "command was not received".into(),
            }
        );
    }
}
