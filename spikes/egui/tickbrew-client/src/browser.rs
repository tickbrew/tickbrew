//! The browser transport (wasm32): `fetch` for `get` and the browser `WebSocket` for `open`. Same contract as the
//! native transport: `Authorization: Bearer` on reads, the subprotocols `tickbrew.v1, bearer.<token>` on watches
//! (browsers cannot set headers on a WebSocket), the same typed errors. It sends GET and nothing else.
//!
//! One browser limit: a script cannot see why a WebSocket handshake failed (it only gets an `error` event). When
//! the handshake fails, `open` therefore repeats the same path as a plain `GET` (a read, with the same bearer
//! token) to give the caller the typed `401`/`403`/`404`/`503` the native transport reads from the handshake.

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use wasm_bindgen::{JsCast, JsValue, closure::Closure};
use wasm_bindgen_futures::JsFuture;
use web_sys::{CloseEvent, Event, Headers, MessageEvent, RequestInit, Response, WebSocket};

use crate::{
    ClientError, HttpReply, MessageStream, Target, Transport,
    frame::{Decoder, Frame, check_selected, subprotocols},
    path::{check_token, without_conflate},
};

/// The browser transport. It uses the page's `fetch` and `WebSocket`, so it is plain `http://`/`ws://` like the
/// native one, and a cross-origin server needs CORS (the Gateway serves the page itself, so the default is not).
#[derive(Debug, Clone, Copy, Default)]
pub struct BrowserTransport;

fn js_message(value: &JsValue) -> String {
    value
        .as_string()
        .or_else(|| {
            js_sys::Reflect::get(value, &"message".into())
                .ok()?
                .as_string()
        })
        .unwrap_or_else(|| format!("{value:?}"))
}

impl Transport for BrowserTransport {
    type Stream = BrowserStream;

    async fn get(&self, target: &Target<'_>) -> Result<HttpReply, ClientError> {
        check_token(target.token)?;
        let url = format!("http://{}{}", target.authority, target.path);
        let lost =
            |e: JsValue| ClientError::Connect(format!("{}: {}", target.authority, js_message(&e)));
        let headers = Headers::new().map_err(lost)?;
        headers
            .set("Authorization", &format!("Bearer {}", target.token))
            .map_err(lost)?;
        headers.set("Accept", "application/json").map_err(lost)?;
        let init = RequestInit::new();
        init.set_method("GET");
        init.set_headers(&headers);
        let window = web_sys::window()
            .ok_or_else(|| ClientError::Transport("there is no browser window".into()))?;
        let response = JsFuture::from(window.fetch_with_str_and_init(&url, &init))
            .await
            .map_err(lost)?;
        let response: Response = response
            .dyn_into()
            .map_err(|_| ClientError::Transport("fetch did not answer a Response".into()))?;
        let status = response.status();
        let buffer = JsFuture::from(
            response
                .array_buffer()
                .map_err(|e| ClientError::Transport(js_message(&e)))?,
        )
        .await
        .map_err(|e| ClientError::Transport(js_message(&e)))?;
        Ok(HttpReply {
            status,
            body: js_sys::Uint8Array::new(&buffer).to_vec(),
        })
    }

    async fn open(&self, target: &Target<'_>) -> Result<BrowserStream, ClientError> {
        check_token(target.token)?;
        let url = format!("ws://{}{}", target.authority, target.path);
        let offer = js_sys::Array::new();
        for protocol in subprotocols(target.token) {
            offer.push(&JsValue::from_str(&protocol));
        }
        let socket = WebSocket::new_with_str_sequence(&url, &offer)
            .map_err(|e| ClientError::InvalidPath(js_message(&e)))?;
        let (tx, mut rx) = unbounded_channel::<Incoming>();
        // The stream owns the socket from here on, so a dropped `open` (cancelled during the handshake) closes it.
        let handlers = Handlers::install(&socket, tx);
        let mut stream = BrowserStream {
            socket,
            rx,
            decoder: Decoder::default(),
            handlers: Some(handlers),
        };
        // The first event decides: `open`, or a failed handshake (`error`, then `close`).
        let opened = match stream.rx.recv().await {
            Some(Incoming::Open) => true,
            Some(Incoming::Frame(_)) | None => false,
        };
        if !opened {
            drop(stream);
            return Err(self.diagnose(target).await);
        }
        check_selected(Some(&stream.socket.protocol()))?;
        Ok(stream)
    }
}

impl BrowserTransport {
    /// The handshake failed and the browser says nothing more: read the same path to find out why.
    async fn diagnose(&self, target: &Target<'_>) -> ClientError {
        let read = Target {
            path: &without_conflate(target.path),
            ..*target
        };
        match self.get(&read).await {
            Ok(reply) if reply.status != 200 => ClientError::from_status(reply.status, &reply.body),
            Ok(_) => ClientError::Connect(format!(
                "{}: the WebSocket handshake failed (the read of the same path succeeded)",
                target.authority
            )),
            Err(e) => e,
        }
    }
}

/// What the socket callbacks send to the stream.
enum Incoming {
    Open,
    Frame(Frame),
}

/// The four callbacks of a socket; they are removed (and freed) when this is dropped.
struct Handlers {
    socket: WebSocket,
    _on_open: Closure<dyn FnMut(Event)>,
    _on_error: Closure<dyn FnMut(Event)>,
    _on_message: Closure<dyn FnMut(MessageEvent)>,
    _on_close: Closure<dyn FnMut(CloseEvent)>,
}

impl Handlers {
    fn install(socket: &WebSocket, tx: UnboundedSender<Incoming>) -> Self {
        let send = move |tx: &UnboundedSender<Incoming>, event| {
            let _ = tx.send(event);
        };
        let on_open = {
            let tx = tx.clone();
            Closure::<dyn FnMut(Event)>::new(move |_| send(&tx, Incoming::Open))
        };
        // A failed handshake and a lost connection both end in `close`; `error` carries nothing to read.
        let on_error = Closure::<dyn FnMut(Event)>::new(|_| {});
        let on_message = {
            let tx = tx.clone();
            Closure::<dyn FnMut(MessageEvent)>::new(move |e: MessageEvent| {
                let frame = match e.data().as_string() {
                    Some(text) => Frame::Text(text),
                    None => Frame::Skip,
                };
                send(&tx, Incoming::Frame(frame));
            })
        };
        let on_close = Closure::<dyn FnMut(CloseEvent)>::new(move |e: CloseEvent| {
            send(&tx, Incoming::Frame(close_frame(e.code(), e.reason())));
        });
        socket.set_onopen(Some(on_open.as_ref().unchecked_ref()));
        socket.set_onerror(Some(on_error.as_ref().unchecked_ref()));
        socket.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
        socket.set_onclose(Some(on_close.as_ref().unchecked_ref()));
        Self {
            socket: socket.clone(),
            _on_open: on_open,
            _on_error: on_error,
            _on_message: on_message,
            _on_close: on_close,
        }
    }
}

impl Drop for Handlers {
    fn drop(&mut self) {
        self.socket.set_onopen(None);
        self.socket.set_onerror(None);
        self.socket.set_onmessage(None);
        self.socket.set_onclose(None);
    }
}

/// A browser `CloseEvent` as a shared [`Frame`]: `1006` means the connection ended with no close frame.
fn close_frame(code: u16, reason: String) -> Frame {
    if code == 1006 {
        Frame::Ended
    } else {
        Frame::Close { code, reason }
    }
}

/// One open watch of the browser transport. Dropping it closes the socket.
pub struct BrowserStream {
    socket: WebSocket,
    rx: UnboundedReceiver<Incoming>,
    decoder: Decoder,
    /// Dropped once the socket has ended, so a later `next_text` finds the channel closed and answers at once.
    handlers: Option<Handlers>,
}

impl MessageStream for BrowserStream {
    async fn next_text(&mut self) -> Result<Option<String>, ClientError> {
        loop {
            if self.decoder.is_done() {
                return Ok(None);
            }
            let frame = match self.rx.recv().await {
                Some(Incoming::Frame(frame)) => frame,
                Some(Incoming::Open) => Frame::Skip,
                None => Frame::Ended,
            };
            if matches!(frame, Frame::Ended | Frame::Close { .. }) {
                // Nothing more can arrive: detach the callbacks (and their senders) so `recv` ends at once.
                self.handlers = None;
            }
            if let Some(result) = self.decoder.accept(frame) {
                return result;
            }
        }
    }
}

impl Drop for BrowserStream {
    fn drop(&mut self) {
        let _ = self.socket.close();
    }
}
