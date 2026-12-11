//! Central authorization: owners, grants and revocation. Runs before dispatch; modules never see a denied request.
//!
//! Rights: `read` allows `read` and `watch`; `execute` allows `exec`. A resource owner holds both and is the
//! only one who can grant or revoke; grantees cannot re-grant. Grants apply to a path and its children.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::RwLock,
};

use serde::Serialize;
use tokio::sync::broadcast;

use crate::error::ApiError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Right {
    Read,
    Execute,
}

impl Right {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "read" => Some(Self::Read),
            "execute" => Some(Self::Execute),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Execute => "execute",
        }
    }
}

/// What a module says an operation needs; the central policy turns it into a decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Requirement {
    /// Any authenticated user.
    Public,
    /// A right on the resource (owner, or a grant on the path or an ancestor).
    Right(Right),
    /// Only the owner of the resource (grant and revoke).
    Owner,
}

/// A grant was revoked; open watches of `user` under `path` must close.
#[derive(Debug, Clone)]
pub struct Revocation {
    pub user: String,
    pub path: String,
}

/// `true` when `prefix` is `path` or one of its ancestors (segment boundaries).
pub fn covers(prefix: &str, path: &str) -> bool {
    path == prefix
        || (path.len() > prefix.len()
            && path.starts_with(prefix)
            && path.as_bytes()[prefix.len()] == b'/')
}

pub struct AccessControl {
    /// Resource path -> owner. Accounts are announced by the engine, so owners are registered while running.
    owners: RwLock<HashMap<String, String>>,
    /// (path, grantee) -> rights.
    grants: RwLock<BTreeMap<(String, String), BTreeSet<Right>>>,
    revocations: broadcast::Sender<Revocation>,
}

impl AccessControl {
    pub fn new(owners: HashMap<String, String>) -> Self {
        Self {
            owners: RwLock::new(owners),
            grants: RwLock::new(BTreeMap::new()),
            revocations: broadcast::channel(64).0,
        }
    }

    pub fn subscribe_revocations(&self) -> broadcast::Receiver<Revocation> {
        self.revocations.subscribe()
    }

    /// Registers `owner` as the owner of `path` (an account announced by the engine).
    pub fn set_owner(&self, path: &str, owner: &str) {
        self.owners
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(path.to_owned(), owner.to_owned());
    }

    /// Forgets the owner of `path` (an account whose name changed). Grants on the path stay where they are.
    pub fn clear_owner(&self, path: &str) {
        self.owners
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(path);
    }

    /// The owner of the longest owned prefix of `path`.
    pub fn owner_of(&self, path: &str) -> Option<String> {
        self.owners
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(p, _)| covers(p, path))
            .max_by_key(|(p, _)| p.len())
            .map(|(_, o)| o.clone())
    }

    /// Rights `user` holds on `path`: everything for the owner, otherwise the union of grants on the path and
    /// its ancestors.
    pub fn rights_of(&self, user: &str, path: &str) -> BTreeSet<Right> {
        if self.owner_of(path).as_deref() == Some(user) {
            return [Right::Read, Right::Execute].into();
        }
        let grants = self.grants.read().unwrap_or_else(|e| e.into_inner());
        grants
            .iter()
            .filter(|((p, u), _)| u == user && covers(p, path))
            .flat_map(|(_, rights)| rights.iter().copied())
            .collect()
    }

    /// The decision for `user` on `path`. Denial is `403 forbidden`.
    pub fn authorize(&self, user: &str, path: &str, need: Requirement) -> Result<(), ApiError> {
        let allowed = match need {
            Requirement::Public => true,
            Requirement::Owner => self.owner_of(path).as_deref() == Some(user),
            Requirement::Right(right) => self.rights_of(user, path).contains(&right),
        };
        if allowed {
            Ok(())
        } else {
            Err(ApiError::forbidden(format!("{user} may not access {path}")))
        }
    }

    /// Adds `rights` for `grantee` on `path` (idempotent).
    pub fn grant(&self, path: &str, grantee: &str, rights: &[Right]) {
        let mut grants = self.grants.write().unwrap_or_else(|e| e.into_inner());
        grants
            .entry((path.to_owned(), grantee.to_owned()))
            .or_default()
            .extend(rights.iter().copied());
    }

    /// Removes every grant of `grantee` on `path` and closes their open watches. `true` when a grant existed.
    pub fn revoke(&self, path: &str, grantee: &str) -> bool {
        let removed = self
            .grants
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(path.to_owned(), grantee.to_owned()))
            .is_some();
        if removed {
            let _ = self.revocations.send(Revocation {
                user: grantee.to_owned(),
                path: path.to_owned(),
            });
        }
        removed
    }

    /// Grants on `path` as `(user, rights)`, ordered by user.
    pub fn grants_on(&self, path: &str) -> Vec<(String, Vec<Right>)> {
        self.grants
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|((p, _), _)| p == path)
            .map(|((_, u), r)| (u.clone(), r.iter().copied().collect()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn acl() -> AccessControl {
        AccessControl::new([("/adapter/sim/TickBrew/sim/SIM-001".to_owned(), "alice".to_owned())].into())
    }

    #[test]
    fn owner_holds_both_rights_and_children_inherit() {
        let a = acl();
        for need in [Right::Read, Right::Execute] {
            assert!(
                a.authorize(
                    "alice",
                    "/adapter/sim/TickBrew/sim/SIM-001/orders",
                    Requirement::Right(need)
                )
                .is_ok()
            );
        }
        assert!(
            a.authorize("alice", "/adapter/sim/TickBrew/sim/SIM-001", Requirement::Owner)
                .is_ok()
        );
    }

    #[test]
    fn grantee_reads_but_cannot_execute_or_regrant() {
        let a = acl();
        let p = "/adapter/sim/TickBrew/sim/SIM-001/orders";
        assert!(
            a.authorize("bob", p, Requirement::Right(Right::Read))
                .is_err()
        );
        a.grant("/adapter/sim/TickBrew/sim/SIM-001", "bob", &[Right::Read]);
        assert!(
            a.authorize("bob", p, Requirement::Right(Right::Read))
                .is_ok()
        );
        assert!(
            a.authorize("bob", p, Requirement::Right(Right::Execute))
                .is_err()
        );
        assert!(
            a.authorize("bob", "/adapter/sim/TickBrew/sim/SIM-001", Requirement::Owner)
                .is_err()
        );
        assert!(
            a.authorize("bob", "/adapter/sim/TickBrew/sim/SIM-0010", Requirement::Right(Right::Read))
                .is_err()
        );
    }

    #[test]
    fn revoke_removes_the_grant_and_announces_it() {
        let a = acl();
        let mut rx = a.subscribe_revocations();
        a.grant("/adapter/sim/TickBrew/sim/SIM-001", "bob", &[Right::Read]);
        assert!(a.revoke("/adapter/sim/TickBrew/sim/SIM-001", "bob"));
        assert_eq!(rx.try_recv().unwrap().user, "bob");
        assert!(!a.revoke("/adapter/sim/TickBrew/sim/SIM-001", "bob"));
        assert!(
            a.authorize(
                "bob",
                "/adapter/sim/TickBrew/sim/SIM-001/orders",
                Requirement::Right(Right::Read)
            )
            .is_err()
        );
    }

    #[test]
    fn owners_can_be_registered_and_moved_while_running() {
        let a = AccessControl::new(HashMap::new());
        let (old, new) = ("/adapter/x/Old/demo/1", "/adapter/x/New/demo/1");
        assert!(a.authorize("alice", old, Requirement::Owner).is_err(), "unannounced: nobody owns it");
        a.set_owner(old, "alice");
        assert!(a.authorize("alice", &format!("{old}/orders"), Requirement::Right(Right::Execute)).is_ok());
        a.clear_owner(old);
        a.set_owner(new, "alice");
        assert!(a.authorize("alice", old, Requirement::Owner).is_err());
        assert!(a.authorize("alice", new, Requirement::Owner).is_ok());
    }
}
