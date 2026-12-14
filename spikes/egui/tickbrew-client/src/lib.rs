//! A typed, read-only client of the TickBrew Gateway (`docs/gateway-api-v1.md`): `read` over HTTP and `watch` over
//! WebSocket on `/v1/ns/<scheme>/<segments>`. There is no `exec` and no POST: this client cannot place, cancel or
//! modify anything.
//!
//! The transport sits behind the [`Transport`] trait; [`TokioTransport`] is the native implementation, and a wasm one
//! can be added without changing [`Client`].

// The traits are used with concrete types; a caller needing `Send` futures names the native implementation.
#![allow(async_fn_in_trait)]

mod client;
mod error;
mod native;
mod path;
mod transport;
pub mod types;

pub use client::{Client, Watch};
pub use error::{ApiError, ClientError};
pub use native::TokioTransport;
pub use transport::{HttpReply, MessageStream, Target, Transport};
