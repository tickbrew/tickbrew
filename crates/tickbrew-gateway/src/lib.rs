//! TickBrew Gateway (`docs/gateway-api-v1.md`): bearer authentication, central authorization, a path-prefix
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
pub mod positions;

use std::sync::Arc;

use access::AccessControl;
use anyhow::Context;
use config::Config;
use module::{Hub, Module};
use orders::OrderBook;
use positions::PositionBook;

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

/// Delay between connection attempts while the engine's `hello` does not match the configuration.
const MISMATCH_RETRY: std::time::Duration = std::time::Duration::from_millis(500);

/// Logs a `hello` that does not match the configuration: both sides, once per distinct difference.
fn log_mismatch(config: &Config, info: &link::EngineInfo, diff: &str, last: &mut Option<String>) {
    if last.as_deref() == Some(diff) {
        return;
    }
    eprintln!(
        "tickbrew: the engine's hello does not match the configuration; the engine stays unavailable.\n  {diff}\n  \
         configuration: accounts {:?}, instruments {:?}\n  hello: accounts {:?}, instruments {:?}",
        config.engine.account_infos(),
        config.engine.instrument_infos(),
        info.accounts,
        info.instruments,
    );
    *last = Some(diff.to_owned());
}

/// Connects to the engine (retrying while it starts), registers the built-in modules and returns the router.
///
/// The engine's `hello` must match the configuration. A mismatch is logged with both sides and the connection
/// is closed: the Gateway still serves, but every `exec` is `503 engine_unavailable` until an engine with a
/// matching `hello` connects (it keeps trying every [`MISMATCH_RETRY`]).
pub async fn build(config: Config) -> anyhow::Result<Router> {
    let hub = Hub::default();
    let orders = Arc::new(OrderBook::new(hub.clone()));
    let positions = Arc::new(PositionBook::new(hub.clone()));
    let handshake = link::handshake(&config.engine_socket, config.timing)
        .await
        .context("connecting to the engine")?;
    let market = Arc::new(market::Market::new(
        config
            .engine
            .instruments
            .iter()
            .map(|i| i.symbol.clone())
            .collect(),
        hub,
    ));
    let link = link::EngineLink::detached();
    let mut last_diff = None;
    match config
        .engine
        .check_hello(&handshake.info.accounts, &handshake.info.instruments)
    {
        Ok(()) => handshake.run(
            config.timing,
            config.order_deadline,
            Arc::clone(&orders),
            Arc::clone(&positions),
            Arc::clone(&market),
            &link,
        ),
        Err(diff) => {
            log_mismatch(&config, &handshake.info, &diff, &mut last_diff);
            drop(handshake);
            let (socket, timing, order_deadline, engine) = (
                config.engine_socket.clone(),
                config.timing,
                config.order_deadline,
                config.engine.clone(),
            );
            let (orders, positions, market, link) = (
                Arc::clone(&orders),
                Arc::clone(&positions),
                Arc::clone(&market),
                link.clone(),
            );
            let config = config.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(MISMATCH_RETRY).await;
                    let Ok(handshake) = link::handshake(&socket, timing).await else {
                        continue;
                    };
                    match engine.check_hello(&handshake.info.accounts, &handshake.info.instruments)
                    {
                        Ok(()) => {
                            handshake.run(timing, order_deadline, orders, positions, market, &link);
                            return;
                        }
                        Err(diff) => log_mismatch(&config, &handshake.info, &diff, &mut last_diff),
                    }
                }
            });
        }
    }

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
        config
            .users
            .iter()
            .map(|u| (u.name.clone(), u.settings.clone()))
            .collect(),
        access,
        orders,
        positions,
        link,
        config.engine.instruments.clone(),
        config.order_deadline,
    )));
    Ok(http::router(Arc::new(gateway), config.static_dir))
}

pub use axum::Router;

/// Serves `router` on `listener` until the future is dropped.
pub async fn serve(listener: tokio::net::TcpListener, router: Router) -> std::io::Result<()> {
    axum::serve(listener, router).await
}
