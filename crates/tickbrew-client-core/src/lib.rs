//! The client core of TickBrew, without any UI (`docs/client-core-contract.md`): canonical names, `read` over HTTP and
//! `watch` over WebSocket (`docs/gateway-api-v1.md`), pure stores, and background account/quote feeds. There is no
//! `exec` and no POST: nothing here can place, cancel or modify anything.
//! [`follow`] keeps a watch open and says what happened to its link.

mod account;
mod client;
mod error;
mod follow;
mod frame;
mod native;
mod path;
mod quotes;
mod store;
mod transport;
pub mod types;

pub use account::AccountFeed;
pub use client::{ANSWER_LIMIT, Client, Watch};
pub use error::{ApiError, ClientError};
pub use follow::{Follow, Waits, WatchEvent, follow};
pub use native::TokioTransport;
pub use quotes::QuoteFeed;
pub use store::{
    AccountLink, AccountStore, AccountStream, AccountView, ListView, QuoteStore, QuoteView,
    StreamStatus, ValueView,
};
pub use transport::{HttpReply, MessageStream, Target, Transport};
