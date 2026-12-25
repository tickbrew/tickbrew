//! A fake Gateway on 127.0.0.1:0 that serves one scripted behavior per connection and reports what it saw.
#![allow(dead_code)]

use std::{collections::VecDeque, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
    sync::{Notify, mpsc},
    time::{sleep, timeout},
};
use tokio_tungstenite::tungstenite::{
    Message,
    handshake::server::{Request, Response},
    protocol::{CloseFrame, frame::coding::CloseCode},
};

/// No wait of a test is longer than this.
pub const BOUND: Duration = Duration::from_secs(5);

/// A URL that refuses connections for as long as the socket lives. The port stays taken, so no other test gets it.
pub fn refusing() -> (TcpSocket, String) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    (socket, url)
}

pub async fn within<F: Future>(future: F) -> F::Output {
    timeout(BOUND, future).await.expect("the wait is bounded")
}

#[derive(Clone)]
pub enum Step {
    Text(String),
    Pause(Duration),
    /// Waits until the test lets it pass.
    Gate(Arc<Notify>),
    Close(u16, &'static str),
    CloseWithoutStatus,
    /// Ends the TCP connection without a close frame.
    Drop,
    /// Keeps the connection and never reads again, so pings get no pong.
    Mute,
}

/// What one connection does. A `Ws` script that does not end the connection keeps reading until the client leaves.
pub enum Conn {
    Ws(Option<&'static str>, Vec<Step>),
    Reply(u16, String),
    /// Reads the request and never answers.
    Hang,
    /// Closes the TCP connection without an answer.
    Drop,
}

pub fn ws(steps: Vec<Step>) -> Conn {
    Conn::Ws(Some("tickbrew.v1"), steps)
}

pub fn text(value: serde_json::Value) -> Step {
    Step::Text(value.to_string())
}

#[derive(Debug, PartialEq, Eq)]
pub enum Seen {
    /// The request target and the offered subprotocols.
    Request(String, String),
    Ping,
    /// The client left a connection.
    Gone,
}

pub struct Fake {
    pub url: String,
    pub seen: mpsc::UnboundedReceiver<Seen>,
}

impl Fake {
    pub async fn next(&mut self) -> Seen {
        within(self.seen.recv()).await.expect("the server is alive")
    }

    /// The target of the next request, whatever else happens before it.
    pub async fn request(&mut self) -> String {
        loop {
            if let Seen::Request(path, _) = self.next().await {
                return path;
            }
        }
    }

    /// Everything seen and not yet taken.
    pub fn drain(&mut self) -> Vec<Seen> {
        std::iter::from_fn(|| self.seen.try_recv().ok()).collect()
    }
}

/// Serves `conns` in the order of arrival; a connection past the script is accepted and stays quiet.
pub async fn serve(conns: Vec<Conn>) -> Fake {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (tx, seen) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut conns = VecDeque::from(conns);
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let conn = conns.pop_front().unwrap_or_else(|| ws(vec![]));
            tokio::spawn(connection(stream, conn, tx.clone()));
        }
    });
    Fake { url, seen }
}

async fn connection(mut stream: TcpStream, conn: Conn, seen: mpsc::UnboundedSender<Seen>) {
    let (selected, steps) = match conn {
        Conn::Ws(selected, steps) => (selected, steps),
        Conn::Drop => {
            let _ = seen.send(Seen::Request(read_head(&mut stream).await, String::new()));
            return;
        }
        Conn::Reply(status, body) => {
            let _ = seen.send(Seen::Request(read_head(&mut stream).await, String::new()));
            let reply = format!(
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(reply.as_bytes()).await;
            let _ = stream.shutdown().await;
            return;
        }
        Conn::Hang => {
            let _ = seen.send(Seen::Request(read_head(&mut stream).await, String::new()));
            let mut buf = [0u8; 256];
            while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {}
            let _ = seen.send(Seen::Gone);
            return;
        }
    };
    let offered = seen.clone();
    let callback = move |req: &Request, mut resp: Response| {
        let protocols = req
            .headers()
            .get("Sec-WebSocket-Protocol")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let _ = offered.send(Seen::Request(req.uri().to_string(), protocols.to_owned()));
        if let Some(p) = selected {
            resp.headers_mut()
                .insert("Sec-WebSocket-Protocol", p.parse().unwrap());
        }
        Ok(resp)
    };
    let Ok(ws) = tokio_tungstenite::accept_hdr_async(stream, callback).await else {
        return;
    };
    let (mut sink, mut stream) = ws.split();
    let pings = seen.clone();
    // Reads while the script sends, so that a ping in the middle of it is seen and answered.
    let read = async move {
        while let Some(Ok(message)) = stream.next().await {
            if message.is_ping() {
                let _ = pings.send(Seen::Ping);
            }
        }
    };
    tokio::pin!(read);
    let script = async {
        for step in steps {
            let sent = match step {
                Step::Text(text) => sink.send(Message::text(text)).await,
                Step::Pause(time) => {
                    sleep(time).await;
                    Ok(())
                }
                Step::Gate(gate) => {
                    gate.notified().await;
                    Ok(())
                }
                Step::Close(code, reason) => {
                    sink.send(Message::Close(Some(CloseFrame {
                        code: CloseCode::from(code),
                        reason: reason.into(),
                    })))
                    .await
                }
                Step::CloseWithoutStatus => sink.send(Message::Close(None)).await,
                end @ (Step::Drop | Step::Mute) => return Some(end),
            };
            if sent.is_err() {
                break;
            }
        }
        None
    };
    tokio::select! {
        () = &mut read => {}
        end = script => match end {
            Some(Step::Drop) => return,
            // Both halves stay, and neither is polled.
            Some(Step::Mute) => std::future::pending().await,
            _ => read.await,
        },
    }
    let _ = seen.send(Seen::Gone);
}

async fn read_head(stream: &mut TcpStream) -> String {
    let mut head = Vec::new();
    let mut buf = [0u8; 1024];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut buf).await.unwrap_or(0);
        if n == 0 {
            break;
        }
        head.extend_from_slice(&buf[..n]);
    }
    let head = String::from_utf8_lossy(&head);
    head.split(' ').nth(1).unwrap_or_default().to_owned()
}
