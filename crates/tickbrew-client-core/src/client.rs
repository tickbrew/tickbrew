use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::time::timeout;

use crate::{
    ClientError, MessageStream, Target, TokioTransport, Transport,
    path::{check_token, encode_segment, parse_base, request_path},
    types::{
        Account, Balance, Instruments, Listing, Orders, Positions, Quote, SearchResults, Whoami,
    },
};

/// How long a `read` or the opening of a watch may take before it is [`ClientError::Timeout`].
pub const ANSWER_LIMIT: Duration = Duration::from_secs(10);

/// A Gateway client. It has `read`, `watch` and one `exec`, the panic close ([`Client::panic_close`]): it cannot submit,
/// modify or close anything else.
pub struct Client<T: Transport = TokioTransport> {
    authority: String,
    token: String,
    pub(crate) transport: T,
}

impl Client<TokioTransport> {
    /// `base_url` is `http://host[:port]` (plain HTTP only); `token` is the bearer token.
    pub fn new(base_url: &str, token: &str) -> Result<Self, ClientError> {
        Self::with_transport(base_url, token, TokioTransport::default())
    }
}

impl<T: Transport> Client<T> {
    pub fn with_transport(base_url: &str, token: &str, transport: T) -> Result<Self, ClientError> {
        check_token(token)?;
        Ok(Self {
            authority: parse_base(base_url)?,
            token: token.to_owned(),
            transport,
        })
    }

    pub(crate) fn target<'a>(&'a self, path: &'a str) -> Target<'a> {
        Target {
            authority: &self.authority,
            path,
            token: &self.token,
        }
    }

    /// `GET /v1/ns/<scheme>/<segments>`: the JSON snapshot of a namespace path (`adapter:/...`, `search:?...`,
    /// `users:/me`, or their HTTP form).
    pub async fn read(&self, path: &str) -> Result<Value, ClientError> {
        let request = request_path(path)?;
        let reply = timeout(ANSWER_LIMIT, self.transport.get(&self.target(&request)))
            .await
            .map_err(|_| ClientError::Timeout)??;
        if reply.status != 200 {
            return Err(ClientError::from_status(reply.status, &reply.body));
        }
        serde_json::from_slice(&reply.body).map_err(|e| ClientError::Decode(e.to_string()))
    }

    /// `read` decoded into `D`.
    pub async fn read_as<D: DeserializeOwned>(&self, path: &str) -> Result<D, ClientError> {
        decode(self.read(path).await?)
    }

    /// Opens a WebSocket watch on the same URL, with the subprotocols `tickbrew.v1, bearer.<token>`.
    pub async fn watch(&self, path: &str) -> Result<Watch<T::Stream>, ClientError> {
        let request = request_path(path)?;
        let stream = timeout(ANSWER_LIMIT, self.transport.open(&self.target(&request)))
            .await
            .map_err(|_| ClientError::Timeout)??;
        Ok(Watch::new(stream))
    }

    pub async fn whoami(&self) -> Result<Whoami, ClientError> {
        self.read_as("users:/me").await
    }

    /// A listing level such as `adapter:/` or `adapter:/cTrader`.
    pub async fn list(&self, path: &str) -> Result<Listing, ClientError> {
        self.read_as(path).await
    }

    /// `search:` with `q`, an optional `kind` (`account` or `instrument`) and an optional `limit` (1-200).
    pub async fn search(
        &self,
        q: &str,
        kind: Option<&str>,
        limit: Option<u32>,
    ) -> Result<SearchResults, ClientError> {
        let mut path = format!("search:?q={}", encode_segment(q));
        if let Some(kind) = kind {
            path.push_str(&format!("&kind={}", encode_segment(kind)));
        }
        if let Some(limit) = limit {
            path.push_str(&format!("&limit={limit}"));
        }
        self.read_as(&path).await
    }

    pub async fn account(&self, account: &str) -> Result<Account, ClientError> {
        self.read_as(account).await
    }

    pub async fn balance(&self, account: &str) -> Result<Balance, ClientError> {
        self.read_as(&format!("{}/balance", account.trim_end_matches('/')))
            .await
    }

    pub async fn instruments(&self, account: &str) -> Result<Instruments, ClientError> {
        self.read_as(&format!("{}/instruments", account.trim_end_matches('/')))
            .await
    }

    pub async fn orders(&self, account: &str) -> Result<Orders, ClientError> {
        self.read_as(&format!("{}/orders", account.trim_end_matches('/')))
            .await
    }

    pub async fn positions(&self, account: &str) -> Result<Positions, ClientError> {
        self.read_as(&format!("{}/positions", account.trim_end_matches('/')))
            .await
    }

    /// The last quote of an instrument (`.../instruments/<kind>/<symbol>`).
    pub async fn quote(&self, instrument: &str) -> Result<Quote, ClientError> {
        self.read_as(&format!("{}/quotes", instrument.trim_end_matches('/')))
            .await
    }

    /// Watches an instrument's quotes (raw: every tick, in order).
    pub async fn watch_quotes(&self, instrument: &str) -> Result<Watch<T::Stream>, ClientError> {
        self.watch(&format!("{}/quotes", instrument.trim_end_matches('/')))
            .await
    }
}

fn decode<D: DeserializeOwned>(value: Value) -> Result<D, ClientError> {
    serde_json::from_value(value).map_err(|e| ClientError::Decode(e.to_string()))
}

/// An open watch: one JSON message per text frame, in order.
pub struct Watch<S: MessageStream> {
    stream: S,
    /// The new path of the last `{"type":"closed","reason":"renamed"}` frame, for the `Renamed` error.
    renamed_path: Option<String>,
}

impl<S: MessageStream> Watch<S> {
    fn new(stream: S) -> Self {
        Self {
            stream,
            renamed_path: None,
        }
    }

    /// The next frame as JSON, closed frame included. Fills the new path into `Renamed`.
    async fn next_frame(&mut self) -> Result<Option<Value>, ClientError> {
        match self.stream.next_text().await {
            Ok(None) => Ok(None),
            Ok(Some(text)) => {
                let value: Value =
                    serde_json::from_str(&text).map_err(|e| ClientError::Decode(e.to_string()))?;
                if is_closed_frame(&value) {
                    self.renamed_path = value["path"].as_str().map(str::to_owned);
                }
                Ok(Some(value))
            }
            Err(ClientError::Renamed { path: None }) => Err(ClientError::Renamed {
                path: self.renamed_path.take(),
            }),
            Err(e) => Err(e),
        }
    }

    /// The next message; `Ok(None)` after a normal close. The Gateway's final `{"type":"closed",...}` frame is
    /// yielded as JSON like any other, and the next call returns the typed close: a revoked grant (4403), a rename
    /// (4410, with the new path from that frame), a lag (1013) or any other abnormal close is a typed `Err`. A frame
    /// that is not JSON is `ClientError::Decode`.
    pub async fn next(&mut self) -> Result<Option<Value>, ClientError> {
        self.next_frame().await
    }

    /// `next`, decoded into `D`. A `closed` frame is never decoded as data: it is skipped, so the caller gets the
    /// typed close error (or `Ok(None)`) that follows it.
    pub async fn next_as<D: DeserializeOwned>(&mut self) -> Result<Option<D>, ClientError> {
        loop {
            match self.next_frame().await? {
                None => return Ok(None),
                Some(value) if is_closed_frame(&value) => continue,
                Some(value) => return decode(value).map(Some),
            }
        }
    }
}

fn is_closed_frame(value: &Value) -> bool {
    value["type"] == "closed"
}
