//! Gateway configuration: development identities, account owners and timing.

use std::{path::PathBuf, time::Duration};

use anyhow::Context;
use serde::Deserialize;

use tickbrew_proto::config::{
    AccountConfig, CacheDatabaseConfig, CtraderConfig, EngineConfig, InstrumentConfig, Oms,
    UserSettings,
};

use crate::{adapter::Account, engine_process::EngineProcessControl, link::LinkTiming};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct User {
    pub name: String,
    pub token: String,
    /// Optional per-user settings (`docs/gateway-api-v1.md` § Configuration).
    #[serde(default)]
    pub settings: UserSettings,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct AccountEntry {
    id: String,
    owner: String,
    /// Simulated accounts only (default netting).
    oms: Option<Oms>,
    /// Required for a simulated account; an entry that names a `ctrader` entry only gives its owner.
    currency: Option<String>,
    starting_balance: Option<String>,
}

/// File format of `serve --config` (`docs/gateway-api-v1.md` § Configuration):
/// `{"users":[{"name":"alice","token":"dev-alice"}],
///   "accounts":[{"id":"SIM-001","owner":"alice","oms":"netting","currency":"USD","starting_balance":"1000000"}],
///   "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
///                   "start_price":"100.00","top_size":"10"}]}`.
///
/// An optional `"ctrader":[{"id":"CT-1","credentials":"/abs/path/ctrader-demo.toml",
/// "ctid_trader_account_id":49906084,"symbols":["EURUSD"]}]` adds one cTrader demo account; its owner is an
/// `accounts` entry with the same id and only `id` and `owner`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    users: Vec<User>,
    #[serde(default)]
    administrators: Vec<String>,
    accounts: Vec<AccountEntry>,
    instruments: Vec<InstrumentConfig>,
    #[serde(default)]
    ctrader: Vec<CtraderConfig>,
    #[serde(default)]
    cache_database: Option<CacheDatabaseConfig>,
    #[serde(default)]
    clx_deadline_ms: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub users: Vec<User>,
    /// Users allowed to administer the installation (never written to the engine's configuration).
    pub administrators: Vec<String>,
    pub accounts: Vec<Account>,
    /// What the engine must be configured with: the accounts (without owners) and the instruments.
    pub engine: EngineConfig,
    pub engine_socket: PathBuf,
    pub timing: LinkTiming,
    /// How long a forwarded order may wait for `submitted`/`denied`/`rejected`/`refused` (3 s).
    pub order_deadline: Duration,
    pub static_dir: Option<PathBuf>,
    /// Supervised engine process state and control handle (defaults to `external`).
    pub engine_process: EngineProcessControl,
}

impl Config {
    /// Built-in development identities: `alice`/`dev-alice` owns `SIM-001`, `bob`/`dev-bob` owns `SIM-002`.
    pub fn dev(engine_socket: PathBuf) -> Self {
        let user = |name: &str| User {
            name: name.into(),
            token: format!("dev-{name}"),
            settings: UserSettings::default(),
        };
        let engine = EngineConfig::dev();
        let owners = ["alice", "bob"];
        Self {
            users: vec![user("alice"), user("bob")],
            administrators: Vec::new(),
            accounts: engine
                .accounts
                .iter()
                .zip(owners)
                .map(|(a, owner)| Account::new(a, owner))
                .collect(),
            engine,
            engine_socket,
            timing: LinkTiming::default(),
            order_deadline: tickbrew_proto::ORDER_DEADLINE,
            static_dir: None,
            engine_process: EngineProcessControl::external(),
        }
    }

    /// Replaces the identities, accounts and instruments with the contents of a `--config` file.
    pub fn load_file(&mut self, path: &std::path::Path) -> anyhow::Result<()> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let file: ConfigFile =
            serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        let mut names = std::collections::HashSet::new();
        let mut tokens = std::collections::HashSet::new();
        for user in &file.users {
            anyhow::ensure!(!user.name.is_empty(), "a user has an empty name");
            anyhow::ensure!(
                !user.token.is_empty(),
                "user {} has an empty token",
                user.name
            );
            anyhow::ensure!(
                names.insert(&user.name),
                "duplicate user name {}",
                user.name
            );
            anyhow::ensure!(
                tokens.insert(&user.token),
                "duplicate token (user {})",
                user.name
            );
        }
        let mut admins = std::collections::HashSet::new();
        for admin in &file.administrators {
            anyhow::ensure!(
                !admin.is_empty(),
                "administrators contains an empty user name"
            );
            anyhow::ensure!(
                names.contains(admin),
                "administrator {admin} is not a configured user"
            );
            anyhow::ensure!(admins.insert(admin), "duplicate administrator {admin}");
        }
        let mut ids = std::collections::HashSet::new();
        for account in &file.accounts {
            anyhow::ensure!(!account.id.is_empty(), "an account has an empty id");
            anyhow::ensure!(
                ids.insert(&account.id),
                "duplicate account id {}",
                account.id
            );

            anyhow::ensure!(
                file.users.iter().any(|u| u.name == account.owner),
                "account {} is owned by unknown user {}",
                account.id,
                account.owner
            );
        }
        // An entry that names a `ctrader` entry only gives its owner; every other entry is a simulated account.
        let is_ctrader = |id: &str| file.ctrader.iter().any(|c| c.id == id);
        let mut simulated = Vec::new();
        for account in &file.accounts {
            if is_ctrader(&account.id) {
                anyhow::ensure!(
                    account.oms.is_none()
                        && account.currency.is_none()
                        && account.starting_balance.is_none(),
                    "account {} names a ctrader entry: it takes only id and owner, not oms, currency or starting_balance",
                    account.id
                );
                continue;
            }
            let currency = account
                .currency
                .clone()
                .with_context(|| format!("account {}: currency is required", account.id))?;
            let starting_balance = account
                .starting_balance
                .clone()
                .with_context(|| format!("account {}: starting_balance is required", account.id))?;
            simulated.push(AccountConfig {
                id: account.id.clone(),
                oms: account.oms.unwrap_or_default(),
                currency,
                starting_balance,
            });
        }
        for entry in &file.ctrader {
            anyhow::ensure!(
                file.accounts.iter().any(|a| a.id == entry.id),
                "ctrader {} has no owner: add an \"accounts\" entry {{\"id\":\"{}\",\"owner\":...}}",
                entry.id,
                entry.id
            );
        }
        let engine = EngineConfig {
            accounts: simulated,
            instruments: file.instruments,
            ctrader: file.ctrader,
            cache_database: file.cache_database,
            clx_deadline_ms: file.clx_deadline_ms,
        };
        engine.validate().map_err(anyhow::Error::msg)?;
        for user in &file.users {
            user.settings
                .validate(&user.name, &engine.accounts, &engine.ctrader)
                .map_err(anyhow::Error::msg)?;
        }
        self.users = file.users;
        self.administrators = file.administrators;
        self.accounts = file
            .accounts
            .iter()
            .map(|a| match engine.account(&a.id) {
                Some(cfg) => Account::new(cfg, &a.owner),
                // A cTrader account: its oms and currency are the venue's and arrive when it is announced.
                None => Account::owner_only(&a.id, &a.owner),
            })
            .collect();
        self.engine = engine;
        Ok(())
    }

    /// The engine has two independent phases. Allow one more second for transport and dispatch.
    pub fn clx_deadline(&self) -> Duration {
        self.engine
            .clx_deadline()
            .saturating_mul(2)
            .saturating_add(Duration::from_secs(1))
    }

    /// The engine's part of the configuration as JSON: accounts without owners and instruments; never users
    /// or tokens. A spawning `serve` writes this to `<runtime-dir>/engine-config.json`.
    pub fn engine_config_json(&self) -> String {
        serde_json::to_string_pretty(&self.engine).expect("a plain data structure serializes")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(text: &str) -> anyhow::Result<Config> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        std::fs::write(&path, text).unwrap();
        let mut config = Config::dev(PathBuf::from("s"));
        config.load_file(&path)?;
        Ok(config)
    }

    const INS: &str = r#"{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}"#;

    fn file(users: &str, accounts: &str) -> String {
        format!(r#"{{"users":[{users}],"accounts":[{accounts}],"instruments":[{INS}]}}"#)
    }

    fn acc(id: &str, owner: &str) -> String {
        format!(r#"{{"id":"{id}","owner":"{owner}","currency":"USD","starting_balance":"1000"}}"#)
    }

    #[test]
    fn rejects_empty_and_duplicate_identities() {
        let ok = file(
            r#"{"name":"a","token":"t1"},{"name":"b","token":"t2"}"#,
            &acc("X", "a"),
        );
        assert!(load(&ok).is_ok());
        let one = acc("X", "a");
        for (users, accounts) in [
            (r#"{"name":"a","token":""}"#.to_owned(), one.clone()),
            (
                r#"{"name":"a","token":"t"},{"name":"b","token":"t"}"#.into(),
                one.clone(),
            ),
            (
                r#"{"name":"a","token":"t"},{"name":"a","token":"u"}"#.into(),
                one.clone(),
            ),
            (r#"{"name":"","token":"t"}"#.into(), one.clone()),
            (r#"{"name":"a","token":"t"}"#.into(), format!("{one},{one}")),
            (r#"{"name":"a","token":"t"}"#.into(), acc("", "a")),
            (r#"{"name":"a","token":"t"}"#.into(), acc("X", "nobody")),
        ] {
            assert!(
                load(&file(&users, &accounts)).is_err(),
                "{users} {accounts}"
            );
        }
    }

    #[test]
    fn a_misspelled_key_in_a_user_entry_is_refused() {
        let text = file(r#"{"name":"a","token":"t","tokem":"x"}"#, &acc("X", "a"));
        assert!(load(&text).is_err());
    }

    #[test]
    fn ids_and_symbols_are_single_path_segments() {
        for bad in ["SIM/orders", "a?b", "a#b", "a b", "..", ".", "a=b"] {
            let users = r#"{"name":"a","token":"t"}"#;
            assert!(load(&file(users, &acc(bad, "a"))).is_err(), "account {bad}");
            let text = file(users, &acc("X", "a")).replace("\"SYN\"", &format!("\"{bad}\""));
            assert!(load(&text).is_err(), "symbol {bad}");
        }
    }

    #[test]
    fn accounts_and_instruments_come_from_the_file() {
        let text = format!(
            r#"{{"users":[{{"name":"a","token":"t"}}],
              "accounts":[{{"id":"H-1","owner":"a","oms":"hedging","currency":"EUR","starting_balance":"5"}},
                          {acct}],
              "instruments":[{INS}]}}"#,
            acct = acc("N-1", "a")
        );
        let config = load(&text).unwrap();
        assert_eq!(config.engine.accounts.len(), 2);
        assert_eq!(config.accounts[0].oms, Oms::Hedging);
        assert_eq!(config.accounts[0].currency, "EUR");
        assert_eq!(
            config.accounts[1].oms,
            Oms::Netting,
            "netting is the default"
        );
        assert_eq!(config.engine.instruments[0].symbol, "SYN");
        // The engine part never carries users, tokens or owners.
        let json = config.engine_config_json();
        for secret in ["\"t\"", "owner", "users", "token", "\"a\""] {
            assert!(!json.contains(secret), "{secret} leaked into {json}");
        }
        let engine: EngineConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(engine, config.engine);
        engine.validate().unwrap();
    }

    fn with_cache_database(cache: &str) -> String {
        let text = file(r#"{"name":"a","token":"t"}"#, &acc("X", "a"));
        format!(
            r#"{},"cache_database":{cache}}}"#,
            text.strip_suffix('}').unwrap()
        )
    }

    #[test]
    fn cache_database_is_optional_and_serialized_for_the_engine() {
        let text = file(r#"{"name":"a","token":"t"}"#, &acc("X", "a"));
        let plain = load(&text).unwrap();
        assert_eq!(plain.engine.cache_database, None);
        assert!(!plain.engine_config_json().contains("cache_database"));

        for (input, host, port) in [
            (
                r#"{"type":"redis","host":"127.0.0.1","port":6390}"#,
                "127.0.0.1",
                6390,
            ),
            (r#"{"type":"redis"}"#, "127.0.0.1", 6379),
        ] {
            let config = load(&with_cache_database(input)).unwrap();
            let cache = config.engine.cache_database.as_ref().unwrap();
            assert_eq!(cache.kind, "redis");
            assert_eq!(cache.host, host);
            assert_eq!(cache.port, port);
            let json: serde_json::Value =
                serde_json::from_str(&config.engine_config_json()).unwrap();
            assert_eq!(
                json["cache_database"],
                serde_json::json!({"type":"redis","host":host,"port":port})
            );
        }
    }

    #[test]
    fn invalid_cache_database_is_a_configuration_error_naming_the_problem() {
        for (input, needle) in [
            (
                r#"{"type":"redis","host":"10.1.2.3"}"#,
                "cache_database.host \"10.1.2.3\": only a loopback cache database is supported",
            ),
            (
                r#"{"type":"redis","port":0}"#,
                "cache_database.port must not be 0",
            ),
            (r#"{"type":"valkey"}"#, "cache_database.type"),
            (
                r#"{"type":"redis","password":"unused"}"#,
                "unknown field `password`",
            ),
        ] {
            let err = load(&with_cache_database(input)).unwrap_err();
            assert!(format!("{err:#}").contains(needle), "{input}: {err:#}");
        }
    }

    #[test]
    fn rejects_invalid_accounts_instruments_and_unknown_fields() {
        let users = r#"{"name":"a","token":"t"}"#;
        let a = acc("X", "a");
        let bad_instruments = [
            "[]".to_owned(),
            format!("[{INS},{INS}]"),
            format!("[{}]", INS.replace("0.25", "0")),
            format!("[{}]", INS.replace("100.00", "100.10")),
        ];
        for ins in bad_instruments {
            let text = format!(r#"{{"users":[{users}],"accounts":[{a}],"instruments":{ins}}}"#);
            assert!(load(&text).is_err(), "{ins}");
        }
        for text in [
            // v0's file had no instruments.
            format!(r#"{{"users":[{users}],"accounts":[{{"id":"X","owner":"a"}}]}}"#),
            format!(r#"{{"users":[{users}],"accounts":[{a}],"instruments":[{INS}],"extra":1}}"#),
            format!(
                r#"{{"users":[{users}],"accounts":[{}],"instruments":[{INS}]}}"#,
                a.replace("\"currency\"", "\"oms\":\"margin\",\"currency\"")
            ),
            format!(
                r#"{{"users":[{users}],"accounts":[{}],"instruments":[{INS}]}}"#,
                a.replace("\"1000\"", "\"0\"")
            ),
        ] {
            assert!(load(&text).is_err(), "{text}");
        }
    }

    #[test]
    fn user_settings_are_optional_and_loaded_with_the_user() {
        let users = r#"{"name":"a","token":"t","settings":{"stop_in_market":"market","accounts":{"X":{"stop_in_market":"reject"}}}},{"name":"b","token":"u"}"#;
        let config = load(&file(users, &acc("X", "a"))).unwrap();
        let a = &config.users[0].settings;
        assert_eq!(
            a.resolve_stop_in_market("Y", None),
            tickbrew_proto::StopInMarket::Market
        );
        assert_eq!(
            a.resolve_stop_in_market("X", None),
            tickbrew_proto::StopInMarket::Reject
        );
        assert_eq!(config.users[1].settings, UserSettings::default());
        // Settings never reach the engine's part of the configuration.
        assert!(!config.engine_config_json().contains("stop_in_market"));
    }

    #[test]
    fn unknown_settings_keys_values_and_accounts_are_configuration_errors() {
        let one = acc("X", "a");
        for settings in [
            r#"{"stop_in_market":"convert"}"#,
            r#"{"stop_in_market":"Market"}"#,
            r#"{"stop_in_market":1}"#,
            r#"{"stop_in_markets":"market"}"#,
            r#"{"accounts":{"X":{"stop_in_market":"nope"}}}"#,
            r#"{"accounts":{"X":{"other":"market"}}}"#,
            r#"{"accounts":{"NOPE":{"stop_in_market":"market"}}}"#,
            r#"{"accounts":{"":{}}}"#,
        ] {
            let users = format!(r#"{{"name":"a","token":"t","settings":{settings}}}"#);
            let err = load(&file(&users, &one)).unwrap_err();
            assert!(!err.to_string().is_empty(), "{settings}");
        }
        // An override for an account that exists but belongs to another user is allowed: it applies to that
        // user's own commands on it.
        let users = r#"{"name":"a","token":"t"},{"name":"b","token":"u","settings":{"accounts":{"X":{"stop_in_market":"market"}}}}"#;
        assert!(load(&file(users, &one)).is_ok());
    }
    fn ct(id: &str) -> String {
        format!(
            r#"{{"id":"{id}","credentials":"/home/u/ctrader-demo.toml","ctid_trader_account_id":49906084,"symbols":["EURUSD"]}}"#
        )
    }

    fn with_ctrader(accounts: &str, ctrader: &str) -> String {
        format!(
            r#"{{"users":[{{"name":"a","token":"t"}},{{"name":"b","token":"u"}}],"accounts":[{accounts}],"instruments":[{INS}],"ctrader":[{ctrader}]}}"#
        )
    }

    // F5: a user's `settings.accounts.<id>` may name a configured ctrader entry; any other id keeps the message.
    #[test]
    fn user_settings_accept_a_ctrader_id_and_still_refuse_an_unknown_one() {
        let accounts = format!("{},{}", acc("X", "a"), r#"{"id":"CT-1","owner":"b"}"#);
        let with = |id: &str| {
            let users = format!(
                r#"{{"name":"a","token":"t","settings":{{"accounts":{{"{id}":{{"stop_in_market":"market"}}}}}}}},{{"name":"b","token":"u"}}"#
            );
            format!(
                r#"{{"users":[{users}],"accounts":[{accounts}],"instruments":[{INS}],"ctrader":[{}]}}"#,
                ct("CT-1")
            )
        };
        let config = load(&with("CT-1")).unwrap();
        assert!(config.users[0].settings.accounts.contains_key("CT-1"));
        assert!(load(&with("X")).is_ok());
        let err = load(&with("NOPE")).unwrap_err().to_string();
        assert!(
            err.contains("settings.accounts names NOPE, which is not a configured account"),
            "{err}"
        );
    }

    #[test]
    fn a_ctrader_entry_gets_its_owner_through_the_accounts_list_by_wire_id() {
        let owner = r#"{"id":"CT-1","owner":"b"}"#;
        let config = load(&with_ctrader(
            &format!("{},{owner}", acc("X", "a")),
            &ct("CT-1"),
        ))
        .unwrap();
        assert_eq!(config.engine.ctrader.len(), 1);
        assert_eq!(config.engine.ctrader[0].id, "CT-1");
        assert_eq!(
            config.engine.accounts.len(),
            1,
            "the engine's simulated accounts are only the simulated ones"
        );
        let owners: Vec<_> = config
            .accounts
            .iter()
            .map(|a| (a.id.as_str(), a.owner.as_str()))
            .collect();
        assert_eq!(owners, [("X", "a"), ("CT-1", "b")]);
        // The engine part carries the credentials path and no secret, owner or user.
        let json = config.engine_config_json();
        assert!(json.contains("/home/u/ctrader-demo.toml"), "{json}");
        for leaked in ["owner", "users", "token", "\"b\""] {
            assert!(!json.contains(leaked), "{leaked} leaked into {json}");
        }
        let engine: EngineConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(engine, config.engine);
        engine.validate().unwrap();
        // A file without `ctrader` behaves as before.
        let plain = load(&file(r#"{"name":"a","token":"t"}"#, &acc("X", "a"))).unwrap();
        assert!(plain.engine.ctrader.is_empty());
        assert!(!plain.engine_config_json().contains("ctrader"));
    }

    #[test]
    fn invalid_ctrader_setups_are_configuration_errors_naming_the_field() {
        let sim = acc("X", "a");
        let owner = r#"{"id":"CT-1","owner":"b"}"#;
        for (name, text, needle) in [
            ("no owner entry", with_ctrader(&sim, &ct("CT-1")), "CT-1"),
            (
                "unknown owner",
                with_ctrader(
                    &format!("{sim},{}", owner.replace("\"b\"", "\"zed\"")),
                    &ct("CT-1"),
                ),
                "zed",
            ),
            (
                "owner entry with a balance",
                with_ctrader(
                    &format!("{sim},{}", owner.replace('}', r#","currency":"USD"}"#)),
                    &ct("CT-1"),
                ),
                "currency",
            ),
            (
                "simulated account without a currency",
                with_ctrader(
                    &format!(r#"{{"id":"X","owner":"a","starting_balance":"1"}},{owner}"#),
                    &ct("CT-1"),
                ),
                "currency",
            ),
            (
                "simulated account without a balance",
                with_ctrader(
                    &format!(r#"{{"id":"X","owner":"a","currency":"USD"}},{owner}"#),
                    &ct("CT-1"),
                ),
                "starting_balance",
            ),
            (
                "simulated entry sharing a ctrader id",
                with_ctrader(&sim, &ct("X")),
                "names a ctrader entry",
            ),
            (
                "relative credentials",
                with_ctrader(
                    &format!("{sim},{owner}"),
                    &ct("CT-1").replace("/home/u/", ""),
                ),
                "ctrader[0].credentials",
            ),
            (
                "two entries",
                with_ctrader(
                    &format!("{sim},{owner},{{\"id\":\"CT-2\",\"owner\":\"b\"}}"),
                    &format!("{},{}", ct("CT-1"), ct("CT-2")),
                ),
                "at most one",
            ),
        ] {
            let err = load(&text).expect_err(name);
            assert!(format!("{err:#}").contains(needle), "{name}: {err:#}");
        }
    }

    #[tokio::test]
    async fn dev_config_defaults_engine_process_to_external() {
        let config = Config::dev(PathBuf::from("engine.sock"));
        assert_eq!(
            config.engine_process.watch.borrow().state,
            crate::engine_process::EngineProcessState::External
        );
        let err = config.engine_process.handle.start().await.unwrap_err();
        assert!(!err.reason.is_empty());
    }

    #[test]
    fn administrators_are_optional_validated_and_never_written_to_engine_config() {
        let base = file(
            r#"{"name":"a","token":"t1"},{"name":"b","token":"t2"}"#,
            &acc("X", "a"),
        );
        let with_admins = |admins: &str| {
            format!(
                r#"{},"administrators":{admins}}}"#,
                base.strip_suffix('}').unwrap()
            )
        };

        // Absent or empty: allowed, nobody is an administrator.
        let absent = load(&base).unwrap();
        assert!(absent.administrators.is_empty());
        let empty = load(&with_admins("[]")).unwrap();
        assert!(empty.administrators.is_empty());

        // Configured existing user: accepted and excluded from engine_config_json.
        let one = load(&with_admins(r#"["a"]"#)).unwrap();
        assert_eq!(one.administrators, vec!["a".to_owned()]);
        let engine_json = one.engine_config_json();
        assert!(
            !engine_json.contains("administrators"),
            "administrators must never reach engine config: {engine_json}"
        );

        // Unknown user, duplicate user, or empty string: configuration errors.
        for (bad, needle) in [
            (r#"["nobody"]"#, "nobody"),
            (r#"["a","a"]"#, "duplicate"),
            (r#"[""]"#, "empty"),
        ] {
            let err = load(&with_admins(bad)).expect_err(bad);
            assert!(
                format!("{err:#}").to_lowercase().contains(needle),
                "{bad}: {err:#}"
            );
        }
    }
}
