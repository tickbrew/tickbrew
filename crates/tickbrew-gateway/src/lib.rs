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
}

impl Gateway {
    /// Registers a module behind its prefix.
    pub fn register(&mut self, module: Arc<dyn Module>) {
        self.modules.push(module);
    }
}

/// Delay between connection attempts while the engine's `hello` does not match the configuration.
const MISMATCH_RETRY: std::time::Duration = std::time::Duration::from_millis(500);

/// Checks an engine's `hello`: required UUID `run_id` plus configured accounts and instruments.
fn check_hello(
    engine: &tickbrew_proto::config::EngineConfig,
    info: &link::EngineInfo,
) -> Result<(), String> {
    let mut diffs = Vec::new();
    if info.run_id.is_empty() {
        diffs.push("run_id: missing".to_owned());
    } else if !tickbrew_proto::is_uuid(&info.run_id) {
        diffs.push(format!("run_id: {:?} is not a UUID", info.run_id));
    }
    if let Err(diff) = engine.check_hello(&info.accounts, &info.instruments) {
        diffs.push(diff);
    }
    if diffs.is_empty() {
        Ok(())
    } else {
        Err(diffs.join("; "))
    }
}

/// Logs a `hello` that does not match the configuration: both sides, once per distinct difference.
fn log_mismatch(config: &Config, info: &link::EngineInfo, diff: &str, last: &mut Option<String>) {
    if last.as_deref() == Some(diff) {
        return;
    }
    eprintln!(
        "tickbrew: the engine's hello does not match the configuration; the engine stays unavailable.\n  {diff}\n  \
         configuration: accounts {:?}, instruments {:?}\n  hello: run_id {:?}, accounts {:?}, instruments {:?}",
        config.engine.account_infos(),
        config.engine.instrument_infos(),
        info.run_id,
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
    let external_orders = Arc::new(ExternalOrderBook::new(hub.clone()));
    let positions = Arc::new(PositionBook::new(hub.clone()));
    let handshake = link::handshake(&config.engine_socket, config.timing)
        .await
        .context("connecting to the engine")?;
    // Accounts have no owner until the engine announces them: names come from whoever delivers the object.
    let access = Arc::new(AccessControl::new(std::collections::HashMap::new()));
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
    let mut last_diff = None;
    match check_hello(&config.engine, &handshake.info) {
        Ok(()) => handshake.run(
            config.timing,
            config.order_deadline,
            Arc::clone(&orders),
            Arc::clone(&external_orders),
            Arc::clone(&positions),
            Arc::clone(&market),
            Arc::clone(&directory),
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
            let (orders, external_orders, positions, market, directory, link) = (
                Arc::clone(&orders),
                Arc::clone(&external_orders),
                Arc::clone(&positions),
                Arc::clone(&market),
                Arc::clone(&directory),
                link.clone(),
            );
            let config = config.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(MISMATCH_RETRY).await;
                    let Ok(handshake) = link::handshake(&socket, timing).await else {
                        continue;
                    };
                    match check_hello(&engine, &handshake.info) {
                        Ok(()) => {
                            handshake.run(
                                timing,
                                order_deadline,
                                orders,
                                external_orders,
                                positions,
                                market,
                                directory,
                                &link,
                            );
                            return;
                        }
                        Err(diff) => log_mismatch(&config, &handshake.info, &diff, &mut last_diff),
                    }
                }
            });
        }
    }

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
    gateway.register(Arc::new(search::Search::new(directory, access)));
    gateway.register(Arc::new(users::Users));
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
            accounts: engine.account_infos(),
            instruments: engine.instrument_infos(),
        };
        assert!(check_hello(&engine, &base).is_ok());

        let missing = link::EngineInfo {
            run_id: String::new(),
            ..base.clone()
        };
        let err = check_hello(&engine, &missing).unwrap_err();
        assert!(err.contains("run_id"), "{err}");

        let invalid = link::EngineInfo {
            run_id: "not-a-uuid".into(),
            ..base
        };
        let err = check_hello(&engine, &invalid).unwrap_err();
        assert!(err.contains("run_id"), "{err}");
    }
}
