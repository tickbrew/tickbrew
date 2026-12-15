//! A typed, read-only client of the TickBrew Gateway (`docs/gateway-api-v1.md`): `read` over HTTP and `watch` over
//! WebSocket on `/v1/ns/<scheme>/<segments>`. There is no `exec` and no POST: this client cannot place, cancel or
//! modify anything.
//!
//! The transport sits behind the [`Transport`] trait; `TokioTransport` is the native implementation and
//! `BrowserTransport` the wasm32 one (`fetch` and the browser `WebSocket`); [`Client`] is the same on both.

// The traits are used with concrete types; a caller needing `Send` futures names the native implementation.
#![allow(async_fn_in_trait)]

#[cfg(target_arch = "wasm32")]
mod browser;
mod client;
mod error;
mod frame;
#[cfg(not(target_arch = "wasm32"))]
mod native;
mod path;
mod transport;
pub mod types;

#[cfg(target_arch = "wasm32")]
pub use browser::BrowserTransport;
pub use client::{Client, Watch};
pub use error::{ApiError, ClientError};
#[cfg(not(target_arch = "wasm32"))]
pub use native::TokioTransport;
/// The transport [`Client::new`] uses on this target: tokio and hyper natively, `fetch` and `WebSocket` in a browser.
#[cfg(not(target_arch = "wasm32"))]
pub type DefaultTransport = TokioTransport;
#[cfg(target_arch = "wasm32")]
pub type DefaultTransport = BrowserTransport;
pub use transport::{HttpReply, MessageStream, Target, Transport};
