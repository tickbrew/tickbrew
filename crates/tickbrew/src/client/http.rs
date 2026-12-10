//! One plain HTTP/1.1 request over TCP (no TLS in v1), with a precise answer to "did the Gateway get it?".

use std::cell::Cell;

use http_body_util::{BodyExt, Full};
use hyper::{Request, body::Bytes};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

pub struct Reply {
    pub status: u16,
    pub body: Vec<u8>,
}

/// Why a request produced no reply.
pub enum Fault {
    /// The connection could not be established: the Gateway never received anything.
    NotSent(String),
    /// The request may have reached the Gateway, but no complete reply came back.
    Lost(String),
}

/// Sends one request. `connected` is set once the TCP connection exists, so that a caller enforcing its own deadline
/// knows whether the Gateway could have received the request.
pub async fn send(
    server: &str,
    token: Option<&str>,
    method: &str,
    path: &str,
    body: Option<Vec<u8>>,
    connected: &Cell<bool>,
) -> Result<Reply, Fault> {
    let stream = TcpStream::connect(server)
        .await
        .map_err(|e| Fault::NotSent(format!("cannot connect to {server}: {e}")))?;
    connected.set(true);
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| Fault::Lost(format!("HTTP handshake with {server} failed: {e}")))?;
    tokio::spawn(connection);
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("Host", server)
        .header("Accept", "application/json")
        .header("Connection", "close");
    if let Some(token) = token {
        request = request.header("Authorization", format!("Bearer {token}"));
    }
    let payload = body.map(Bytes::from);
    if payload.is_some() {
        request = request.header("Content-Type", "application/json");
    }
    let request = request
        .body(Full::new(payload.unwrap_or_default()))
        .map_err(|e| Fault::NotSent(format!("invalid request: {e}")))?;
    let lost = |e: hyper::Error| Fault::Lost(format!("no complete reply from {server}: {e}"));
    let response = sender.send_request(request).await.map_err(lost)?;
    let status = response.status().as_u16();
    let body = response.into_body().collect().await.map_err(lost)?;
    Ok(Reply {
        status,
        body: body.to_bytes().to_vec(),
    })
}
