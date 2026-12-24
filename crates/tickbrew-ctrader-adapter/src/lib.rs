//! NautilusTrader clients for cTrader.

pub mod client;
pub mod execution;
pub mod instruments;
pub mod owners;

pub use client::{
    CatalogHandle, CtraderDataClient, CtraderDataClientConfig, CtraderDataClientFactory, Stats,
};
pub use execution::{
    CtraderExecutionClient, CtraderExecutionClientConfig, CtraderExecutionClientFactory, ExecStats,
    ResolvedAccount, resolve_account, resolve_oms_type,
};
pub use instruments::{CatalogEntry, LoadedInstrument, SharedInstruments};
pub use owners::{ORDER_LABEL, SharedOwners};

pub use execution::catch_up::{AccountLinkState, CatchUpComparison, CatchUpOrder, SharedCatchUp};
