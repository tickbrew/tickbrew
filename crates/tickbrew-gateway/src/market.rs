//! Quote state: the last quote of every instrument of every account, and the fan-out to quote watches.
//!
//! An instrument belongs to the account that trades it (`docs/namespace-v2.md`), so quotes are keyed by the
//! instrument's canonical name. A simulated quote names no account: it is shared by every simulated account that
//! trades the symbol, and each one gets its own record; a quote that names an account applies to it alone. Read access is decided by the `adapter` module, by account;
//! there is no public market data.

use std::{collections::HashMap, sync::Mutex};

use serde_json::{Value, json};
use tickbrew_proto::{EngineMessage, config::SIM_ADAPTER};

use crate::{directory::Directory, module::Hub, module::WatchSource};

/// Last quote per instrument, fed from engine `quote` messages.
pub struct Market {
    last: Mutex<HashMap<String, Value>>,
    hub: Hub,
}

fn topic(instrument_key: &str) -> String {
    format!("quote:{instrument_key}")
}

impl Market {
    pub fn new(hub: Hub) -> Self {
        Self {
            last: Mutex::new(HashMap::new()),
            hub,
        }
    }

    /// Stores and publishes an engine `quote` for the accounts it applies to: the one it names, or else every
    /// simulated account that trades the symbol.
    pub fn apply_engine(&self, msg: &EngineMessage, directory: &Directory) {
        let EngineMessage::Quote {
            account,
            symbol,
            bid,
            ask,
            bid_size,
            ask_size,
            ts_event,
        } = msg
        else {
            return;
        };
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        for target in directory.accounts() {
            let applies = match account {
                Some(wire_id) => *wire_id == target.wire_id,
                // A quote without an account comes from the simulation; a broker account only takes its own.
                None => target.adapter == SIM_ADAPTER,
            };
            if !applies {
                continue;
            }
            for instrument in target.instruments.iter().filter(|i| i.symbol == *symbol) {
                let key = target.instrument_key(&instrument.kind, &instrument.symbol);
                let quote = json!({
                    "path": key, "bid": bid, "ask": ask,
                    "bid_size": bid_size, "ask_size": ask_size, "ts_event": ts_event,
                });
                last.insert(key.clone(), quote.clone());
                // Published under the lock so a watch that subscribes and reads the last quote never misses one.
                self.hub.publish(&topic(&key), with_type(&quote));
            }
        }
    }

    /// The last quote of the instrument named `instrument_key`.
    pub fn last(&self, instrument_key: &str) -> Option<Value> {
        self.last
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(instrument_key)
            .cloned()
    }

    /// The last quote as a first message and a subscription to the next ones.
    pub fn watch(&self, instrument_key: &str) -> WatchSource {
        let last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        let rx = self.hub.subscribe(&topic(instrument_key));
        let initial = last.get(instrument_key).map(with_type).into_iter().collect();
        WatchSource { initial, rx }
    }
}

fn with_type(quote: &Value) -> Value {
    let mut quote = quote.clone();
    quote["type"] = json!("quote");
    quote
}
