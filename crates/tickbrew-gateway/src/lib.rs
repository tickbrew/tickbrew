//! TickBrew Gateway (`docs/gateway-api-v1.md`): bearer authentication, central authorization, a path-prefix
//! module router, the engine link and watch fan-out.
//!
//! Authorization runs before dispatch. A module sits behind a prefix (`/adapter`, `/search`, `/users`) and only
//! sees requests the central policy allowed. Objects have one canonical name each (`docs/namespace-v2.md`). NautilusTrader, through the engine, is the only authority for order
//! state.

pub mod access;
pub mod adapter;
mod clx;
pub mod config;
pub mod directory;
pub mod engine;
pub mod engine_process;
pub mod error;
pub mod external_orders;
mod http;
pub mod link;
pub mod market;
pub mod module;
pub mod names;
pub mod orders;
pub mod positions;
pub mod search;
mod settings;
pub mod users;

use std::sync::Arc;

use access::AccessControl;
use anyhow::Context;
use config::Config;
use directory::Directory;
use external_orders::ExternalOrderBook;
use module::{Hub, Module};
use orders::OrderBook;
use positions::PositionBook;

/// Shared state of the running Gateway.
pub struct Gateway {
    pub(crate) tokens: std::collections::HashMap<String, String>,
    pub(crate) access: Arc<AccessControl>,
    pub(crate) modules: Vec<Arc<dyn Module>>,
    pub(crate) _link_handle: Option<link::LinkHandle>,
}

impl Gateway {
    /// Registers a module behind its prefix.
    pub fn register(&mut self, module: Arc<dyn Module>) {
        self.modules.push(module);
    }
}

/// Connects to the engine (retrying while it starts), registers the built-in modules and returns the router.
///
/// One link owner task owns the connection for the life of the Gateway and stops when the Gateway is
/// dropped. `build` returns once the first matching connection finishes `replay_done`, or immediately
/// after a first mismatching `hello` (while the owner keeps retrying every `timing.retry_interval`).
/// Whenever a link is lost, the owner reconnects automatically; ordinary commands return `503
/// engine_unavailable` until `replay_done`, and nothing is resent.
pub async fn build(config: Config) -> anyhow::Result<Router> {
    let hub = Hub::default();
    let orders = Arc::new(OrderBook::new(hub.clone()));
    let external_orders = Arc::new(ExternalOrderBook::new(hub.clone()));
    let positions = Arc::new(PositionBook::new(hub.clone()));
    // Accounts have no owner until the engine announces them: names come from whoever delivers the object.
    let access = Arc::new(AccessControl::with_administrators(
        std::collections::HashMap::new(),
        config.administrators.clone(),
    ));
    let directory = Arc::new(Directory::new(
        hub.clone(),
        Arc::clone(&access),
        config
            .accounts
            .iter()
            .map(|a| (a.id.clone(), a.owner.clone()))
            .collect(),
    ));
    // Accounts of the configuration are simulated ones: their whole canonical name is configured, so their
    // owners hold them from startup and an owner gets `503 engine_unavailable` (not 403) while the engine is
    // unavailable. A name only known at connect time stays nonexistent until the engine announces it.
    directory.announce_hello(
        &config.engine.account_infos(),
        &config.engine.instrument_infos(),
    );
    let market = Arc::new(market::Market::new(hub));
    let link = link::EngineLink::detached();

    let (link_handle, ready) = link::spawn_owner_with_process(
        config.engine_socket.clone(),
        config.engine.clone(),
        config.timing,
        config.order_deadline,
        Arc::clone(&orders),
        Arc::clone(&external_orders),
        Arc::clone(&positions),
        Arc::clone(&market),
        Arc::clone(&directory),
        link.clone(),
        config.engine_process.watch.clone(),
    );
    ready
        .await
        .map_err(|_| anyhow::anyhow!("engine link owner stopped during startup"))?
        .context("connecting to the engine")?;

    let users: Vec<String> = config.users.iter().map(|u| u.name.clone()).collect();
    let mut gateway = Gateway {
        tokens: config
            .users
            .iter()
            .map(|u| (u.token.clone(), u.name.clone()))
            .collect(),
        access: Arc::clone(&access),
        modules: Vec::new(),
        _link_handle: Some(link_handle),
    };
    gateway.register(Arc::new(adapter::Adapter::new(
        users,
        config
            .users
            .iter()
            .map(|u| (u.name.clone(), u.settings.clone()))
            .collect(),
        access.clone(),
        Arc::clone(&directory),
        orders,
        external_orders,
        positions,
        market,
        link,
        config.order_deadline,
        config.clx_deadline(),
    )));
    gateway.register(Arc::new(search::Search::new(
        directory,
        Arc::clone(&access),
    )));
    gateway.register(Arc::new(users::Users));
    gateway.register(Arc::new(engine::Engine::new(config.engine_process, access)));
    Ok(http::router(Arc::new(gateway), config.static_dir))
}

pub use axum::Router;

/// Serves `router` on `listener` until the future is dropped.
pub async fn serve(listener: tokio::net::TcpListener, router: Router) -> std::io::Result<()> {
    axum::serve(listener, router).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check_hello_requires_a_uuid_run_id() {
        let engine = tickbrew_proto::config::EngineConfig::dev();
        let base = link::EngineInfo {
            run_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a".into(),
            started_at: None,
            accounts: engine.account_infos(),
            instruments: engine.instrument_infos(),
        };
        assert!(link::check_hello(&engine, &base).is_ok());

        let missing = link::EngineInfo {
            run_id: String::new(),
            ..base.clone()
        };
        let err = link::check_hello(&engine, &missing).unwrap_err();
        assert!(err.contains("run_id"), "{err}");

        let invalid = link::EngineInfo {
            run_id: "not-a-uuid".into(),
            ..base
        };
        let err = link::check_hello(&engine, &invalid).unwrap_err();
        assert!(err.contains("run_id"), "{err}");
    }
}
