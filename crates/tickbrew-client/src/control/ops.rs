//! The operations the channel serves, and the requests as they come on the wire. Anything that is not in [`SERVED`]
//! is `forbidden`, like a path without rights. `client:/window`, `client:/views`, `workspaces:`, `client:/clx` and
//! `client:/screen` are added here, with their arm in `channel`.

use serde_json::{Map, Value};
use tickbrew_client_core::control::{
    AgentGrant, ControlOperation, RecordOperation, check_operation,
};

use crate::state::Action;

pub(super) const ROOT: &str = "client:/";
pub(super) const SESSION: &str = "client:/session";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Verb {
    Read,
    Watch,
    Exec,
}

impl Verb {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Watch => "watch",
            Self::Exec => "exec",
        }
    }
}

#[derive(Debug)]
pub(super) struct Served {
    pub path: &'static str,
    pub verb: Verb,
    /// `body.op` of an `exec`.
    pub name: Option<&'static str>,
    /// Which decides the rights it needs.
    pub operation: ControlOperation,
}

const fn served(
    path: &'static str,
    verb: Verb,
    name: Option<&'static str>,
    operation: ControlOperation,
) -> Served {
    Served {
        path,
        verb,
        name,
        operation,
    }
}

pub(super) const SERVED: &[Served] = &[
    served(ROOT, Verb::Read, None, ControlOperation::ReadRoot),
    served(SESSION, Verb::Read, None, ControlOperation::ReadSession),
    served(SESSION, Verb::Watch, None, ControlOperation::ReadSession),
    served(
        SESSION,
        Verb::Exec,
        Some("select_account"),
        ControlOperation::SelectAccount,
    ),
    served(SESSION, Verb::Exec, Some("retry"), ControlOperation::Retry),
];

/// One request of an agent.
#[derive(Debug)]
pub(super) struct Request {
    pub id: u64,
    pub verb: Verb,
    pub path: String,
    pub body: Map<String, Value>,
}

impl Request {
    /// Reads the request of a JSON object whose `id` is `id`; the error says what is wrong with it.
    pub(super) fn parse(id: u64, mut object: Map<String, Value>) -> Result<Self, &'static str> {
        object.remove("id");
        let verb = match object.remove("op").as_ref().and_then(Value::as_str) {
            Some("read") => Verb::Read,
            Some("watch") => Verb::Watch,
            Some("exec") => Verb::Exec,
            _ => return Err("op must be read, watch or exec"),
        };
        let Some(Value::String(path)) = object.remove("path") else {
            return Err("path must be a text");
        };
        let body = match object.remove("body") {
            None => Map::new(),
            Some(Value::Object(body)) => body,
            Some(_) => return Err("body must be an object"),
        };
        if !object.is_empty() {
            return Err("a request has id, op, path and body only");
        }
        Ok(Self {
            id,
            verb,
            path,
            body,
        })
    }

    /// The operation asked for, if the channel serves it.
    pub(super) fn served(&self) -> Option<&'static Served> {
        let name = match self.verb {
            Verb::Exec => Some(self.body.get("op")?.as_str()?),
            Verb::Read | Verb::Watch => None,
        };
        SERVED
            .iter()
            .find(|s| s.path == self.path && s.verb == self.verb && s.name == name)
    }

    pub(super) fn record_operation(&self) -> RecordOperation {
        match (self.verb, self.served()) {
            (Verb::Watch, _) => RecordOperation::Watch,
            (_, Some(served)) => served.operation.into(),
            (Verb::Read, None) => RecordOperation::Read,
            (Verb::Exec, None) => RecordOperation::Unknown,
        }
    }

    /// The action an `exec` asks for, from a body that has exactly its fields. Read after the rights are checked.
    pub(super) fn action(&self, operation: ControlOperation) -> Option<Action> {
        match operation {
            ControlOperation::SelectAccount if self.body.len() == 2 => self
                .body
                .get("account")
                .and_then(Value::as_str)
                .map(|account| Action::SelectAccount(account.to_owned())),
            ControlOperation::Retry if self.body.len() == 1 => Some(Action::RetryConnect),
            _ => None,
        }
    }
}

/// The operations an agent with `grant` may use, as `client:/` lists them.
pub(super) fn permitted(grant: &AgentGrant) -> Value {
    let operations: Vec<Value> = SERVED
        .iter()
        .filter(|served| check_operation(grant, served.operation).is_ok())
        .map(|served| {
            let mut entry = Map::new();
            entry.insert("path".to_owned(), served.path.into());
            entry.insert("op".to_owned(), served.verb.as_str().into());
            if let Some(name) = served.name {
                entry.insert("name".to_owned(), name.into());
            }
            Value::Object(entry)
        })
        .collect();
    serde_json::json!({ "operations": operations })
}
