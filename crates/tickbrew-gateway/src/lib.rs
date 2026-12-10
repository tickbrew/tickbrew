//! TickBrew Gateway (`docs/gateway-api-v0.md`): bearer authentication, central authorization, a path-prefix
//! module router, the engine link and watch fan-out.
//!
//! Authorization runs before dispatch. A module sits behind a prefix (`/market`, `/accounts`) and only sees
//! requests the central policy allowed. NautilusTrader, through the engine, is the only authority for order
//! state.

pub mod access;
pub mod accounts;
pub mod config;
pub mod error;
mod http;
pub mod link;
pub mod market;
pub mod module;
pub mod orders;

use std::sync::Arc;

use access::AccessControl;
use anyhow::Context;
use config::Config;
use module::{Hub, Module};
use orders::OrderBook;

/// Shared state of the running Gateway.
pub struct Gateway {
    pub(crate) tokens: std::collections::HashMap<String, String>,
    pub(crate) access: Arc<AccessControl>,
    pub(crate) modules: Vec<Arc<dyn Module>>,
}

impl Gateway {
    /// Registers a module behind its prefix.
    pub fn register(&mut self, module: Arc<dyn Module>) {
        self.modules.push(module);
    }
}

/// Connects to the engine (retrying while it starts), registers the built-in modules and returns the router.
pub async fn build(config: Config) -> anyhow::Result<Router> {
    let hub = Hub::default();
    let orders = Arc::new(OrderBook::new(hub.clone()));
    let handshake = link::handshake(&config.engine_socket, config.timing)
        .await
        .context("connecting to the engine")?;
    let info = handshake.info.clone();
    let market = Arc::new(market::Market::new(
        info.instruments.iter().map(|i| i.symbol.clone()).collect(),
        hub,
    ));
    let link = handshake.run(config.timing, Arc::clone(&orders), Arc::clone(&market));

    let access = Arc::new(AccessControl::new(
        config
            .accounts
            .iter()
            .map(|a| (format!("/accounts/{}", a.id), a.owner.clone()))
            .collect(),
    ));
    let users: Vec<String> = config.users.iter().map(|u| u.name.clone()).collect();
    let mut gateway = Gateway {
        tokens: config
            .users
            .iter()
            .map(|u| (u.token.clone(), u.name.clone()))
            .collect(),
        access: Arc::clone(&access),
        modules: Vec::new(),
    };
    gateway.register(market);
    gateway.register(Arc::new(accounts::Accounts::new(
        config.accounts,
        users,
        access,
        orders,
        link,
        info,
        config.order_deadline,
    )));
    Ok(http::router(Arc::new(gateway), config.static_dir))
}

pub use axum::Router;

/// Serves `router` on `listener` until the future is dropped.
pub async fn serve(listener: tokio::net::TcpListener, router: Router) -> std::io::Result<()> {
    axum::serve(listener, router).await
}
