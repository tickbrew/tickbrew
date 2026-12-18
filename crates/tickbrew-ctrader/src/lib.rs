//! cTrader Open API support: generated messages, framing, wire conversions, the campaign
//! breakeven formula, the credentials loader, the URL allow-list and the demo-guarded async
//! [`session::Session`]. The session refuses every payload type that changes trading state except the
//! four order requests of the minimal, demo-only order path (new, amend and cancel order, and the close of a
//! position).

pub mod breakeven;
pub mod convert;
pub mod credentials;
#[cfg(feature = "fault-switches")]
pub mod fault;
pub mod framing;
pub mod rate;
pub mod session;
#[cfg(feature = "test-util")]
pub mod testing;
pub mod url;

/// Messages generated from the vendored `.proto` files (they declare no package).
#[allow(clippy::all, clippy::pedantic, missing_docs)]
pub mod pb {
    include!(concat!(env!("OUT_DIR"), "/_.rs"));
}
