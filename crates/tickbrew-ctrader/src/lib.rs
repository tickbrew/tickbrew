//! cTrader Open API protocol support: generated messages, framing, wire conversions and the
//! campaign breakeven formula. No network code and no credentials live here.

pub mod breakeven;
pub mod convert;
pub mod framing;

/// Messages generated from the vendored `.proto` files (they declare no package).
#[allow(clippy::all, clippy::pedantic, missing_docs)]
pub mod pb {
    include!(concat!(env!("OUT_DIR"), "/_.rs"));
}
