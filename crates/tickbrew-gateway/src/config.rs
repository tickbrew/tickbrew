//! Gateway configuration: development identities, account owners and timing.

use std::{path::PathBuf, time::Duration};

use anyhow::Context;
use serde::Deserialize;

use crate::{accounts::Account, link::LinkTiming};

#[derive(Debug, Clone, Deserialize)]
pub struct User {
    pub name: String,
    pub token: String,
}

#[derive(Debug, Clone, Deserialize)]
struct AccountEntry {
    id: String,
    owner: String,
}

/// File format of `--dev-users`:
/// `{"users":[{"name":"alice","token":"dev-alice"}],"accounts":[{"id":"SIM-001","owner":"alice"}]}`.
#[derive(Debug, Deserialize)]
struct UsersFile {
    users: Vec<User>,
    accounts: Vec<AccountEntry>,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub users: Vec<User>,
    pub accounts: Vec<Account>,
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
        };
        let account = |id: &str, owner: &str| Account {
            id: id.into(),
            owner: owner.into(),
        };
        Self {
            users: vec![user("alice"), user("bob")],
            accounts: vec![account("SIM-001", "alice"), account("SIM-002", "bob")],
            engine_socket,
            timing: LinkTiming::default(),
            order_deadline: Duration::from_secs(3),
            static_dir: None,
        }
    }

    /// Replaces the identities and owners with the contents of a `--dev-users` file.
    pub fn load_users(&mut self, path: &std::path::Path) -> anyhow::Result<()> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let file: UsersFile =
            serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        for account in &file.accounts {
            anyhow::ensure!(
                file.users.iter().any(|u| u.name == account.owner),
                "account {} is owned by unknown user {}",
                account.id,
                account.owner
            );
        }
        self.users = file.users;
        self.accounts = file
            .accounts
            .into_iter()
            .map(|a| Account {
                id: a.id,
                owner: a.owner,
            })
            .collect();
        Ok(())
    }
}
