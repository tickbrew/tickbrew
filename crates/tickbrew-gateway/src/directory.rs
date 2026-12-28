//! The directory of announced accounts (`docs/namespace-v2.md`): which accounts exist, under which name, who owns
//! them, which instruments each one trades and the last balance NautilusTrader reported.
//!
//! The engine announces accounts in `hello` and later in `account_update`; the name parts are exactly what the
//! adapter delivered. An account exists once announced (never a placeholder before) and only when the
//! configuration names its owner: an announced account nobody owns is not published.

use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

use serde_json::{Value, json};
use tickbrew_proto::{AccountInfo, InstrumentInfo, LinkState};
use tokio::sync::broadcast;

use crate::{
    access::AccessControl,
    module::Hub,
    names::{adapter_name, encode_segment},
    orders::now_ns,
};

/// An announced account.
#[derive(Debug, Clone)]
pub struct DirAccount {
    /// The id the engine's commands and events use.
    pub wire_id: String,
    pub adapter: String,
    pub broker: String,
    pub environment: String,
    /// The account number the broker shows.
    pub number: String,
    pub oms: String,
    pub currency: String,
    pub owner: String,
    /// The canonical name, `adapter:/<adapter>/<broker>/<environment>/<number>`.
    pub key: String,
    /// The authorization path, `/adapter/<adapter>/<broker>/<environment>/<number>` (canonical segments).
    pub access_path: String,
    pub instruments: Vec<InstrumentInfo>,
}

impl DirAccount {
    /// The four name parts, decoded, in path order.
    pub fn parts(&self) -> [&str; 4] {
        [&self.adapter, &self.broker, &self.environment, &self.number]
    }

    /// Whether this account is backed by the local simulator rather than a broker venue.
    pub fn is_simulated(&self) -> bool {
        self.adapter == tickbrew_proto::config::SIM_ADAPTER
    }

    /// The canonical name of one of this account's instruments.
    pub fn instrument_key(&self, kind: &str, symbol: &str) -> String {
        format!(
            "{}/instruments/{}/{}",
            self.key,
            encode_segment(kind),
            encode_segment(symbol)
        )
    }

    pub fn instrument(&self, kind: &str, symbol: &str) -> Option<&InstrumentInfo> {
        self.instruments
            .iter()
            .find(|i| i.kind == kind && i.symbol == symbol)
    }

    /// The `<entry>` of `docs/namespace-v2.md`: fields the adapter did not report are omitted.
    pub fn instrument_entry(&self, i: &InstrumentInfo) -> Value {
        let mut entry = json!({
            "path": self.instrument_key(&i.kind, &i.symbol),
            "symbol": i.symbol,
            "kind": i.kind,
            "quote_currency": i.quote_currency,
            "price_precision": i.price_precision,
            "tick_size": i.tick_size,
            "size_increment": i.size_increment,
        });
        if let Some(description) = &i.description {
            entry["description"] = json!(description);
        }
        if let Some(lot_size) = &i.lot_size {
            entry["lot_size"] = json!(lot_size);
        }
        if !i.attributes.is_empty() {
            entry["attributes"] = json!(i.attributes);
        }
        entry
    }
}

#[derive(Default)]
struct Inner {
    accounts: Vec<DirAccount>,
    /// Last balance message by account key.
    balances: HashMap<String, Value>,
    settings: HashMap<String, Value>,
    /// Last venue link state (`state`, `connected`, `ts_event`) by the account id of the wire, so it follows
    /// a rename: the engine sends it again only when it changes.
    links: HashMap<String, Value>,
    /// When the engine link was lost, until the next replay finishes (`replay_done`). It is the link
    /// of every account that has no venue link; it is not stored in `links` because no engine would
    /// ever replace it there.
    lost_at: Option<u64>,
    /// True between a matching `hello` and `replay_done`: `set_link` stores in `staged_links`
    /// without publishing so `<account>/link` stays `unknown` until the replay ends.
    replaying: bool,
    /// Venue links reported during the current replay, keyed by wire id.
    staged_links: HashMap<String, Value>,
}

impl Inner {
    /// The link of the account `wire_id`: its venue link or, without the engine, the one of the loss.
    fn link(&self, wire_id: &str) -> Option<Value> {
        self.links.get(wire_id).cloned().or_else(|| {
            let lost_at = self.lost_at?;
            self.accounts
                .iter()
                .any(|a| a.wire_id == wire_id)
                .then(|| unknown_link(lost_at))
        })
    }
}

pub struct Directory {
    inner: RwLock<Inner>,
    access: Arc<AccessControl>,
    hub: Hub,
    /// Configured owners by the account id of the wire.
    owners: HashMap<String, String>,
}

fn balance_topic(key: &str) -> String {
    format!("balance:{key}")
}

fn link_topic(wire_id: &str) -> String {
    format!("link:{wire_id}")
}

/// The link of an account without a venue link when the engine link was lost at `lost_at`.
fn unknown_link(lost_at: u64) -> Value {
    json!({"state": "unknown", "connected": false, "ts_event": lost_at})
}

/// `<account>/link`: the stored link state with the account's path.
fn link_body(key: &str, link: &Value) -> Value {
    let mut body = link.clone();
    body["path"] = json!(key);
    body
}

fn link_message(key: &str, link: &Value) -> Value {
    let mut message = link_body(key, link);
    message["type"] = json!("link");
    message
}

impl Directory {
    pub fn new(hub: Hub, access: Arc<AccessControl>, owners: HashMap<String, String>) -> Self {
        Self {
            inner: RwLock::default(),
            access,
            hub,
            owners,
        }
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Records `info` and its instruments (an account announced in `hello` or by `account_update`), replacing
    /// what was known about the same account id. An account the configuration does not give an owner is ignored.
    pub fn announce(&self, info: &AccountInfo, instruments: &[InstrumentInfo]) {
        let Some(owner) = self.owners.get(&info.account) else {
            return;
        };
        let parts = [&info.adapter, &info.broker, &info.environment, &info.number];
        if let Some(part) = parts
            .iter()
            .find(|p| p.is_empty() || **p == "." || **p == "..")
        {
            eprintln!(
                "tickbrew: WARN: ignoring the announcement of account {:?}: a name part is {part:?}, which can never name an object",
                info.account
            );
            return;
        }
        let account = DirAccount {
            wire_id: info.account.clone(),
            adapter: info.adapter.clone(),
            broker: info.broker.clone(),
            environment: info.environment.clone(),
            number: info.number.clone(),
            oms: info.oms.clone(),
            currency: info.currency.clone(),
            owner: owner.clone(),
            key: adapter_name(&parts),
            access_path: format!(
                "/adapter/{}",
                parts
                    .iter()
                    .map(|p| encode_segment(p))
                    .collect::<Vec<_>>()
                    .join("/")
            ),
            instruments: instruments
                .iter()
                .filter(|i| i.accounts.contains(&info.account))
                .cloned()
                .collect(),
        };
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        // The first holder of a name keeps it: another account asking for it is refused.
        if let Some(holder) = inner
            .accounts
            .iter()
            .find(|a| a.key == account.key && a.wire_id != info.account)
        {
            eprintln!(
                "tickbrew: WARN: ignoring the announcement of account {:?}: its name {} is held by account {:?}",
                info.account, account.key, holder.wire_id
            );
            return;
        }
        match inner
            .accounts
            .iter_mut()
            .find(|a| a.wire_id == info.account)
        {
            Some(old) => {
                if old.access_path != account.access_path {
                    // The owner and the grants follow the account; the watches under the old name are closed.
                    self.access
                        .rename(&old.access_path, &account.access_path, &account.key);
                }
                self.access.set_owner(&account.access_path, owner);
                *old = account;
            }
            None => {
                self.access.set_owner(&account.access_path, owner);
                inner.accounts.push(account);
            }
        }
    }

    /// Announces every account of a `hello` with the instruments that name it.
    pub fn announce_hello(&self, accounts: &[AccountInfo], instruments: &[InstrumentInfo]) {
        for account in accounts {
            self.announce(account, instruments);
        }
    }

    pub fn accounts(&self) -> Vec<DirAccount> {
        self.read().accounts.clone()
    }

    /// The account with exactly these (decoded) name parts.
    pub fn by_name(&self, parts: &[String]) -> Option<DirAccount> {
        self.read()
            .accounts
            .iter()
            .find(|a| {
                parts.len() == 4 && a.parts().iter().zip(parts).all(|(a, b)| *a == b.as_str())
            })
            .cloned()
    }

    pub fn by_wire(&self, id: &str) -> Option<DirAccount> {
        self.read()
            .accounts
            .iter()
            .find(|a| a.wire_id == id)
            .cloned()
    }

    pub fn by_key(&self, key: &str) -> Option<DirAccount> {
        self.read().accounts.iter().find(|a| a.key == key).cloned()
    }

    /// Retain exactly the engine's values by wire id; canonical names can change.
    pub(crate) fn set_settings(
        &self,
        wire_id: &str,
        persisted: bool,
        settings: &Value,
    ) -> Option<Value> {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let account = inner.accounts.iter().find(|a| a.wire_id == wire_id)?;
        let defaults = serde_json::to_value(tickbrew_proto::AccountSettings::default()).ok()?;
        let values: serde_json::Map<String, Value> = settings
            .as_object()?
            .iter()
            .map(|(key, value)| {
                (
                    key.clone(),
                    json!({"value":value,"default":defaults.get(key).map(|d| d == value)}),
                )
            })
            .collect();
        let body = json!({"persisted":persisted,"settings":values});
        let mut result = body.clone();
        result["path"] = json!(account.key);
        inner.settings.insert(wire_id.to_owned(), body);
        let mut message = result.clone();
        message["type"] = json!("settings");
        self.hub.publish(&format!("settings:{wire_id}"), message);
        Some(result)
    }

    pub(crate) fn settings(&self, wire_id: &str) -> Option<Value> {
        let inner = self.read();
        Self::settings_body(&inner, wire_id)
    }

    fn settings_body(inner: &Inner, wire_id: &str) -> Option<Value> {
        let account = inner.accounts.iter().find(|a| a.wire_id == wire_id)?;
        let mut body = inner.settings.get(wire_id)?.clone();
        body["path"] = json!(account.key);
        Some(body)
    }

    pub(crate) fn settings_and_subscribe(
        &self,
        wire_id: &str,
    ) -> (Option<Value>, broadcast::Receiver<Arc<Value>>) {
        let inner = self.read();
        let rx = self.hub.subscribe(&format!("settings:{wire_id}"));
        let last = Self::settings_body(&inner, wire_id).map(|mut body| {
            body["type"] = json!("settings");
            body
        });
        (last, rx)
    }

    /// Stores and publishes the balance NautilusTrader reported for the account `wire_id`.
    pub fn set_balance(&self, wire_id: &str, currency: &str, balance: &str, ts_event: u64) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let Some(key) = inner
            .accounts
            .iter()
            .find(|a| a.wire_id == wire_id)
            .map(|a| a.key.clone())
        else {
            return;
        };
        let value =
            json!({"path": key, "currency": currency, "balance": balance, "ts_event": ts_event});
        inner.balances.insert(key.clone(), value.clone());
        let mut message = value;
        message["type"] = json!("balance");
        // Published under the lock so a watch that subscribes and reads the balance never misses one.
        self.hub.publish(&balance_topic(&key), message);
    }

    pub fn balance(&self, key: &str) -> Option<Value> {
        self.read().balances.get(key).cloned()
    }

    /// The last balance (as a watch message) and a subscription, taken together.
    pub fn balance_and_subscribe(
        &self,
        key: &str,
    ) -> (Option<Value>, broadcast::Receiver<Arc<Value>>) {
        let inner = self.read();
        let rx = self.hub.subscribe(&balance_topic(key));
        let last = inner.balances.get(key).cloned().map(|mut v| {
            v["type"] = json!("balance");
            v
        });
        (last, rx)
    }

    /// Stores and publishes the venue link state the engine reported for the account `wire_id`; a repeat of the
    /// stored value publishes nothing. While replaying or asking, stores only and waits for
    /// [`Directory::replay_done`]. Returns the account's canonical key when a live link was published as
    /// `current` and connected.
    pub fn set_link(
        &self,
        wire_id: &str,
        state: LinkState,
        connected: bool,
        ts_event: u64,
    ) -> Option<String> {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let key = inner
            .accounts
            .iter()
            .find(|a| a.wire_id == wire_id)
            .map(|a| a.key.clone())?;
        let value = json!({"state": state, "connected": connected, "ts_event": ts_event});
        if inner.replaying {
            inner.staged_links.insert(wire_id.to_owned(), value);
            return None;
        }
        if inner.links.get(wire_id) != Some(&value) {
            let message = link_message(&key, &value);
            inner.links.insert(wire_id.to_owned(), value);
            // Published under the lock so a watch that subscribes and reads the link never misses one.
            self.hub.publish(&link_topic(wire_id), message);
        }
        (state == LinkState::Current && connected).then_some(key)
    }

    /// Without the engine nothing is known about any account: the link of each one becomes `unknown` and not
    /// connected. A venue link keeps its `ts_event`; an account without one (a simulated account) gets the time
    /// of the loss. Calling it again publishes nothing.
    pub fn links_lost(&self) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner.replaying = false;
        inner.staged_links.clear();
        if inner.lost_at.is_some() {
            return;
        }
        let lost_at = now_ns();
        inner.lost_at = Some(lost_at);
        let Inner {
            accounts, links, ..
        } = &mut *inner;
        for account in accounts.iter() {
            let message = match links.get_mut(&account.wire_id) {
                Some(link) if link["state"] == "unknown" => continue,
                Some(link) => {
                    link["state"] = json!("unknown");
                    link["connected"] = json!(false);
                    link_message(&account.key, link)
                }
                None => link_message(&account.key, &unknown_link(lost_at)),
            };
            self.hub.publish(&link_topic(&account.wire_id), message);
        }
    }

    /// Starts a replay: keeps any existing loss visible until [`Directory::replay_done`] and stages
    /// venue links reported during the replay instead of publishing them early.
    pub(crate) fn begin_replay(&self) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner.replaying = true;
        inner.staged_links.clear();
    }

    /// Ends replay/asking and publishes the resulting link state on open watches.
    /// Accounts with a venue link publish what the engine reported; simulated accounts publish
    /// explicit `null` fields to take back a prior loss while reads still answer `404` and new
    /// watches start with no message. Returns the canonical keys of accounts whose published link is
    /// `current` and connected.
    pub(crate) fn replay_done(&self) -> Vec<String> {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner.replaying = false;
        let was_lost = inner.lost_at.take().is_some();
        let staged = std::mem::take(&mut inner.staged_links);
        let accounts: Vec<(String, String)> = inner
            .accounts
            .iter()
            .map(|a| (a.wire_id.clone(), a.key.clone()))
            .collect();
        let mut current_connected = Vec::new();
        for (wire_id, key) in accounts {
            if let Some(value) = staged.get(&wire_id) {
                if inner.links.get(&wire_id) != Some(value) {
                    let message = link_message(&key, value);
                    inner.links.insert(wire_id.clone(), value.clone());
                    self.hub.publish(&link_topic(&wire_id), message);
                }
                if value["state"] == "current" && value["connected"] == true {
                    current_connected.push(key);
                }
            } else if was_lost && !inner.links.contains_key(&wire_id) {
                let message = json!({
                    "type": "link",
                    "path": key,
                    "state": Value::Null,
                    "connected": Value::Null,
                    "ts_event": Value::Null,
                });
                self.hub.publish(&link_topic(&wire_id), message);
            } else if let Some(existing) = inner.links.get(&wire_id)
                && existing["state"] == "current"
                && existing["connected"] == true
            {
                current_connected.push(key);
            }
        }
        current_connected
    }

    /// The `link` field of the account's read bodies.
    pub fn link(&self, wire_id: &str) -> Option<Value> {
        self.read().link(wire_id)
    }

    /// The last link state (as a watch message) and a subscription, taken together.
    pub fn link_and_subscribe(
        &self,
        key: &str,
        wire_id: &str,
    ) -> (Option<Value>, broadcast::Receiver<Arc<Value>>) {
        let inner = self.read();
        let rx = self.hub.subscribe(&link_topic(wire_id));
        let last = inner.link(wire_id).map(|link| link_message(key, &link));
        (last, rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(id: &str, adapter: &str, broker: &str, number: &str) -> AccountInfo {
        AccountInfo {
            account: id.into(),
            adapter: adapter.into(),
            broker: broker.into(),
            environment: "demo".into(),
            number: number.into(),
            oms: "hedging".into(),
            currency: "USD".into(),
        }
    }

    fn instrument(symbol: &str, accounts: &[&str]) -> InstrumentInfo {
        InstrumentInfo {
            symbol: symbol.into(),
            kind: "cfd".into(),
            tick_size: "0.00001".into(),
            price_precision: 5,
            size_increment: "1000".into(),
            size_precision: 0,
            quote_currency: "USD".into(),
            lot_size: Some("100000".into()),
            description: Some("Euro vs US Dollar".into()),
            attributes: [("asset_class".to_owned(), "Forex".to_owned())].into(),
            accounts: accounts.iter().map(|a| (*a).to_owned()).collect(),
        }
    }

    fn directory() -> (Directory, Arc<AccessControl>) {
        let access = Arc::new(AccessControl::new(HashMap::new()));
        let owners = HashMap::from([("CT-1".to_owned(), "alice".to_owned())]);
        (
            Directory::new(Hub::default(), Arc::clone(&access), owners),
            access,
        )
    }

    #[test]
    fn an_account_exists_once_announced_under_the_delivered_name_and_has_its_owner() {
        let (dir, access) = directory();
        assert!(
            dir.accounts().is_empty(),
            "no placeholder before the announcement"
        );
        dir.announce(
            &info("CT-1", "cTrader", "Fusion Markets", "10161651"),
            &[
                instrument("EURUSD", &["CT-1"]),
                instrument("GBPUSD", &["OTHER"]),
            ],
        );
        let account = dir.by_wire("CT-1").unwrap();
        assert_eq!(
            account.key,
            "adapter:/cTrader/Fusion%20Markets/demo/10161651"
        );
        assert_eq!(
            account.access_path,
            "/adapter/cTrader/Fusion%20Markets/demo/10161651"
        );
        assert_eq!(
            account.instruments.len(),
            1,
            "only the instruments that name the account"
        );
        assert_eq!(
            access
                .owner_of("/adapter/cTrader/Fusion%20Markets/demo/10161651/orders")
                .as_deref(),
            Some("alice")
        );
        assert!(
            dir.by_name(&[
                "cTrader".into(),
                "Fusion Markets".into(),
                "demo".into(),
                "10161651".into()
            ])
            .is_some()
        );
        assert!(dir.by_name(&["cTrader".into()]).is_none());
        let entry = account.instrument_entry(&account.instruments[0]);
        assert_eq!(
            entry,
            json!({"path":"adapter:/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD",
                "symbol":"EURUSD","kind":"cfd","description":"Euro vs US Dollar","quote_currency":"USD",
                "price_precision":5,"tick_size":"0.00001","size_increment":"1000","lot_size":"100000",
                "attributes":{"asset_class":"Forex"}})
        );
    }

    #[test]
    fn an_account_nobody_owns_is_not_published_and_an_update_moves_the_name() {
        let (dir, access) = directory();
        dir.announce(&info("UNOWNED", "cTrader", "B", "1"), &[]);
        assert!(dir.accounts().is_empty());
        dir.announce(&info("CT-1", "cTrader", "B", "1"), &[]);
        dir.announce(&info("CT-1", "cTrader", "Fusion Markets", "2"), &[]);
        assert_eq!(dir.accounts().len(), 1);
        assert_eq!(access.owner_of("/adapter/cTrader/B/demo/1"), None);
        assert_eq!(
            access
                .owner_of("/adapter/cTrader/Fusion%20Markets/demo/2")
                .as_deref(),
            Some("alice")
        );
    }
}
