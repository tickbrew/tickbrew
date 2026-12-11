//! Gateway configuration: development identities, account owners and timing.

use std::{path::PathBuf, time::Duration};

use anyhow::Context;
use serde::Deserialize;

use tickbrew_proto::config::{AccountConfig, EngineConfig, InstrumentConfig, Oms, UserSettings};

use crate::{accounts::Account, link::LinkTiming};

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
    #[serde(default)]
    oms: Oms,
    currency: String,
    starting_balance: String,
}

/// File format of `serve --config` (`docs/gateway-api-v1.md` § Configuration):
/// `{"users":[{"name":"alice","token":"dev-alice"}],
///   "accounts":[{"id":"SIM-001","owner":"alice","oms":"netting","currency":"USD","starting_balance":"1000000"}],
///   "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
///                   "start_price":"100.00","top_size":"10"}]}`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    users: Vec<User>,
    accounts: Vec<AccountEntry>,
    instruments: Vec<InstrumentConfig>,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub users: Vec<User>,
    pub accounts: Vec<Account>,
    /// What the engine must be configured with: the accounts (without owners) and the instruments.
    pub engine: EngineConfig,
    pub engine_socket: PathBuf,
    pub timing: LinkTiming,
    /// How long a forwarded order may wait for `submitted`/`denied`/`rejected`/`refused` (3 s).
    pub order_deadline: Duration,
    pub static_dir: Option<PathBuf>,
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
            accounts: engine
                .accounts
                .iter()
                .zip(owners)
                .map(|(a, owner)| Account::new(a, owner))
                .collect(),
            engine,
            engine_socket,
            timing: LinkTiming::default(),
            order_deadline: Duration::from_secs(3),
            static_dir: None,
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
        let engine = EngineConfig {
            accounts: file
                .accounts
                .iter()
                .map(|a| AccountConfig {
                    id: a.id.clone(),
                    oms: a.oms,
                    currency: a.currency.clone(),
                    starting_balance: a.starting_balance.clone(),
                })
                .collect(),
            instruments: file.instruments,
        };
        engine.validate().map_err(anyhow::Error::msg)?;
        for user in &file.users {
            user.settings
                .validate(&user.name, &engine.accounts)
                .map_err(anyhow::Error::msg)?;
        }
        self.users = file.users;
        self.accounts = file
            .accounts
            .iter()
            .zip(&engine.accounts)
            .map(|(a, cfg)| Account::new(cfg, &a.owner))
            .collect();
        self.engine = engine;
        Ok(())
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
}
