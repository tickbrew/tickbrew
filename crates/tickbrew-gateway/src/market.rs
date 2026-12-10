//! `/market`: last quote and quote watch, readable by every authenticated user.

use std::{collections::HashMap, sync::Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use tickbrew_proto::EngineMessage;

use crate::{
    access::Requirement,
    error::ApiError,
    module::{Caller, ExecReply, Hub, Module, Op, WatchSource},
};

/// Last quote per symbol, fed from engine `quote` messages.
pub struct Market {
    symbols: Vec<String>,
    last: Mutex<HashMap<String, Value>>,
    hub: Hub,
}

impl Market {
    pub fn new(symbols: Vec<String>, hub: Hub) -> Self {
        Self {
            symbols,
            last: Mutex::new(HashMap::new()),
            hub,
        }
    }

    pub fn apply_engine(&self, msg: &EngineMessage) {
        let EngineMessage::Quote {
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
        let quote = json!({
            "symbol": symbol, "bid": bid, "ask": ask,
            "bid_size": bid_size, "ask_size": ask_size, "ts_event": ts_event,
        });
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        last.insert(symbol.clone(), quote.clone());
        // Published under the lock so a watch that subscribes and reads the last quote never misses one.
        self.hub
            .publish(&format!("quote:{symbol}"), with_type(&quote));
    }

    fn symbol_of<'a>(&self, sub: &'a str) -> Result<&'a str, ApiError> {
        let symbol = sub
            .strip_prefix('/')
            .and_then(|s| s.strip_suffix("/quotes"))
            .filter(|s| self.symbols.iter().any(|known| known == s));
        symbol.ok_or_else(|| ApiError::not_found("unknown market path"))
    }
}

fn with_type(quote: &Value) -> Value {
    let mut quote = quote.clone();
    quote["type"] = json!("quote");
    quote
}

#[async_trait]
impl Module for Market {
    fn prefix(&self) -> &'static str {
        "/market"
    }

    fn requirement(&self, sub: &str, op: Op, _: Option<&Value>) -> Result<Requirement, ApiError> {
        self.symbol_of(sub)?;
        Ok(match op {
            Op::Read | Op::Watch => Requirement::Public,
            // Nobody owns /market, so nobody holds `execute` on it.
            Op::Exec => Requirement::Right(crate::access::Right::Execute),
        })
    }

    fn exec_precheck(&self, _: &str) -> Option<Requirement> {
        None
    }

    async fn read(&self, _: &Caller, sub: &str) -> Result<Value, ApiError> {
        let symbol = self.symbol_of(sub)?;
        self.last
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(symbol)
            .cloned()
            .ok_or_else(|| ApiError::not_found("no quote yet"))
    }

    async fn watch(&self, _: &Caller, sub: &str) -> Result<WatchSource, ApiError> {
        let symbol = self.symbol_of(sub)?;
        let last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        let rx = self.hub.subscribe(&format!("quote:{symbol}"));
        let initial = last.get(symbol).map(with_type).into_iter().collect();
        Ok(WatchSource { initial, rx })
    }

    async fn exec(&self, _: &Caller, _: &str, _: Value) -> Result<ExecReply, ApiError> {
        Err(ApiError::invalid("/market has no exec operations"))
    }
}
