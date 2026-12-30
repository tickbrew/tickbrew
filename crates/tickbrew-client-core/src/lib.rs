//! The client core of TickBrew, without any UI (`docs/client-core-contract.md`): canonical names, `read` over HTTP and
//! `watch` over WebSocket (`docs/gateway-api-v1.md`), pure stores, background account/quote/engine feeds, and the
//! workspace document with its local file. The two `exec` operations are the panic close of an account
//! (`Client::panic_close`) and starting a stopped supervised engine (`Client::start_engine`): nothing else here can
//! place, cancel or modify anything.
//! [`follow`] keeps a watch open and says what happened to its link.

mod account;
mod bars;
mod client;
mod clx;
pub mod control;
mod engine;
mod error;
mod follow;
mod frame;
mod native;
mod path;
mod quotes;
mod store;
mod transport;
pub mod types;
mod workspace;
mod workspace_file;

pub use account::AccountFeed;
pub use bars::{BASE_BAR_LIMIT, Bar, BarsView};
pub use client::{ANSWER_LIMIT, Client, Watch};
pub use clx::{
    Authority, CLX_LIMIT, CloseResult, CloseVerdict, ClxSettings, IncompleteAccount, PanicClose,
    PanicCloseOutcome, PanicCloseReport,
};
pub use engine::{
    ENGINE_PATH, ENGINE_START_LIMIT, EngineFeed, EngineStore, EngineView, StartEngineOutcome,
};
pub use error::{ApiError, ClientError};
pub use follow::{Follow, Waits, WatchEvent, follow};
pub use native::TokioTransport;
pub use quotes::QuoteFeed;
pub use store::{
    AccountLink, AccountStore, AccountStream, AccountView, EngineRestartLoss, ListView, QuoteStore,
    QuoteView, StreamStatus, ValueView,
};
pub use transport::{HttpReply, MessageStream, PostError, Target, Transport};
pub use types::{EngineExit, EngineState, EngineStatus};
pub use workspace::{
    ArrangementNode, Layout, LinkGroup, Live, Privacy, SplitAxis, View, ViewLive, VisibleRange,
    WORKSPACE_SCHEMA, Window, Workspace, WorkspaceError, WorkspaceOp,
};
pub use workspace_file::{WorkspaceFile, WorkspaceFileError, WorkspaceLoad};
