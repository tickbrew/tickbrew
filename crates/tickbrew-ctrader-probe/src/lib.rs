//! `ctrader-probe`: a demo-account probe of the cTrader Open API. The whole flow runs against any
//! WebSocket URL, so tests point it at a local scripted server.

pub mod config;
pub mod conn;
pub mod flow;
mod hedging;
mod label;
mod stops;

pub use flow::{Options, Summary, run, validate_url};

/// Everything that can stop the probe. Messages never contain credentials.
#[derive(Debug)]
pub enum ProbeError {
    Config(config::ConfigError),
    Connect(String),
    Closed,
    /// The access token was invalidated or expired; refresh it (the probe never rewrites the file).
    TokenInvalidated(String),
    Remote {
        code: String,
        description: String,
    },
    Protocol(String),
    Refused(String),
    /// `--url` is not the demo endpoint or a loopback test server.
    BadUrl(String),
    Output(std::io::ErrorKind),
}

impl std::fmt::Display for ProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Config(e) => write!(f, "{e}"),
            Self::Connect(e) => write!(f, "connection failed: {e}"),
            Self::Closed => write!(f, "the server closed the connection"),
            Self::TokenInvalidated(r) => write!(
                f,
                "the access token was invalidated or has expired ({r}); refresh the token and update the credentials file"
            ),
            Self::Remote { code, description } => write!(f, "server error {code}: {description}"),
            Self::Protocol(e) => write!(f, "protocol error: {e}"),
            Self::Refused(e) => write!(f, "refused: {e}"),
            Self::BadUrl(u) => write!(
                f,
                "url not allowed: {u} (only wss://demo.ctraderapi.com[:port], ws://127.0.0.1:<port> or ws://[::1]:<port>)"
            ),
            Self::Output(k) => write!(f, "cannot write output ({k})"),
        }
    }
}

impl std::error::Error for ProbeError {}

impl From<config::ConfigError> for ProbeError {
    fn from(e: config::ConfigError) -> Self {
        Self::Config(e)
    }
}

impl ProbeError {
    /// Process exit code: 2 for a refused URL, 3 for an invalidated token, 1 otherwise.
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::BadUrl(_) => 2,
            Self::TokenInvalidated(_) => 3,
            _ => 1,
        }
    }
}
