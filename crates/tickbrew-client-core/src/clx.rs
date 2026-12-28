//! The panic close (CLX) of one account (`docs/gateway-api-v1.md` § Panic close), the only thing this crate does that
//! acts on an account. One [`PanicClose`] is one `command_id` and at most one `POST`: nothing is ever resent, and
//! whatever does not prove an outcome is [`PanicCloseOutcome::Unknown`].

use std::time::Duration;

use serde_json::{Value, json};
use uuid::Uuid;

use crate::{ApiError, Client, ClientError, HttpReply, PostError, Transport, path::request_path};

/// How long a panic close waits for its answer, as `tickbrew clx` does.
pub const CLX_LIMIT: Duration = Duration::from_secs(30);

/// How long reading the settings before the confirmation may take.
const SETTINGS_LIMIT: Duration = Duration::from_secs(1);

/// One panic close of one account, ready to be sent. The `command_id` exists before anything is sent, and sending
/// consumes the value: it is never sent twice.
#[derive(Debug)]
pub struct PanicClose {
    account: String,
    command_id: String,
    limit: Duration,
}

impl PanicClose {
    /// `account` is a canonical account path, `adapter:/<adapter>/<broker>/<environment>/<account>`. Nothing else is
    /// accepted, `adapter:/` (every account) included.
    pub fn new(account: &str) -> Result<Self, ClientError> {
        let segments = account.strip_prefix("adapter:/").unwrap_or_default();
        let is_account = segments.split('/').count() == 4
            && segments
                .split('/')
                .all(|s| !matches!(s, "" | "." | "..") && !s.contains('?'));
        if !is_account || request_path(account).is_err() {
            return Err(ClientError::InvalidPath(format!(
                "not an account path: {account:?}"
            )));
        }
        Ok(Self {
            account: account.to_owned(),
            command_id: Uuid::new_v4().to_string(),
            limit: CLX_LIMIT,
        })
    }

    pub fn command_id(&self) -> &str {
        &self.command_id
    }

    pub fn account(&self) -> &str {
        &self.account
    }

    /// Another limit than [`CLX_LIMIT`].
    pub fn with_limit(mut self, limit: Duration) -> Self {
        self.limit = limit;
        self
    }
}

/// What became of one [`PanicClose`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PanicCloseOutcome {
    /// The request never left: nothing was done.
    NotSent {
        cause: String,
    },
    /// The Gateway refused it with a status and an error that prove that nothing was done.
    Refused {
        code: String,
        message: String,
    },
    /// Nothing proves what happened: the reply was lost, late or not the contract's. Nothing was resent.
    Unknown {
        command_id: String,
        cause: String,
    },
    Answered(PanicCloseReport),
}

/// The Gateway's reply. Texts are as it gave them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PanicCloseReport {
    pub command_id: String,
    pub accounts: Vec<String>,
    pub complete: bool,
    pub reason: Option<String>,
    pub results: Vec<CloseResult>,
    pub incomplete_accounts: Vec<IncompleteAccount>,
}

/// One action on an order or a position. A field the Gateway did not send is empty, and an empty or new `outcome`
/// makes the verdict unknown.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CloseResult {
    pub account: String,
    pub target: String,
    pub target_id: String,
    pub symbol: String,
    pub outcome: String,
    pub reason: Option<String>,
    /// Empty when no execution was sent.
    pub child_command_id: String,
    pub order_command_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncompleteAccount {
    pub account: String,
    pub reason: String,
}

/// What a report says in one word, with the rule and precedence of `tickbrew clx`'s exit code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseVerdict {
    /// The summary is incomplete, an account could not be checked, or an action's outcome is unknown.
    Unknown,
    /// Something is known to be left: rejected, not closed, or of unknown owner.
    NotEverythingClosed,
    /// Nothing is left that had to be closed. `left_external` were left on purpose (`authority = own`).
    Done { left_external: usize },
}

impl PanicCloseReport {
    pub fn verdict(&self) -> CloseVerdict {
        let outcomes = || self.results.iter().map(|r| r.outcome.as_str());
        let known = |outcome: &str| {
            matches!(
                outcome,
                "canceled"
                    | "closed"
                    | "filled"
                    | "left_external"
                    | "left_unknown_owner"
                    | "rejected"
                    | "not_closed"
            )
        };
        if !self.complete || !self.incomplete_accounts.is_empty() || !outcomes().all(known) {
            CloseVerdict::Unknown
        } else if outcomes().any(|o| matches!(o, "rejected" | "not_closed" | "left_unknown_owner"))
        {
            CloseVerdict::NotEverythingClosed
        } else {
            CloseVerdict::Done {
                left_external: outcomes().filter(|o| *o == "left_external").count(),
            }
        }
    }
}

/// The account's `authority` setting; `Unspecified` when it could not be read as `full` or `own`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Authority {
    Full,
    Own,
    #[default]
    Unspecified,
}

/// What the confirmation of a panic close needs to know. The default is what every failure to read gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClxSettings {
    /// `false` only when `warnings_confirm` is explicitly `off`.
    pub confirm: bool,
    pub authority: Authority,
}

impl Default for ClxSettings {
    fn default() -> Self {
        Self {
            confirm: true,
            authority: Authority::Unspecified,
        }
    }
}

impl<T: Transport> Client<T> {
    /// Sends `request` once: `POST` to the account's path. Nothing is retried, and the outcome says what is known.
    pub async fn panic_close(&self, request: PanicClose) -> PanicCloseOutcome {
        let PanicClose {
            account,
            command_id,
            limit,
        } = request;
        let path = match request_path(&account) {
            Ok(path) => path,
            Err(e) => {
                return PanicCloseOutcome::NotSent {
                    cause: e.to_string(),
                };
            }
        };
        let body = json!({"op": "panic_close", "command_id": command_id}).to_string();
        let sent = self
            .transport
            .post(&self.target(&path), body.into_bytes(), limit)
            .await;
        match sent {
            Ok(reply) => outcome_of(&reply, &account, command_id),
            Err(PostError::NotSent(e)) => PanicCloseOutcome::NotSent {
                cause: e.to_string(),
            },
            Err(PostError::Lost(e)) => PanicCloseOutcome::Unknown {
                command_id,
                cause: e.to_string(),
            },
        }
    }

    /// `<account>/settings`, read within a second. Every failure asks for confirmation.
    pub async fn clx_settings(&self, account: &str) -> ClxSettings {
        let path = format!("{account}/settings");
        let Ok(Ok(reply)) = tokio::time::timeout(SETTINGS_LIMIT, self.read(&path)).await else {
            return ClxSettings::default();
        };
        let value = |key: &str| reply["settings"][key]["value"].as_str();
        ClxSettings {
            confirm: value("warnings_confirm") != Some("off"),
            authority: match value("authority") {
                Some("full") => Authority::Full,
                Some("own") => Authority::Own,
                _ => Authority::Unspecified,
            },
        }
    }
}

fn outcome_of(reply: &HttpReply, account: &str, command_id: String) -> PanicCloseOutcome {
    let error = ApiError::from_body(&reply.body);
    // The statuses `tickbrew clx` takes as a refusal, and only with the Gateway's own error body.
    let refused = !error.code.is_empty()
        && match reply.status {
            400 | 401 | 403 | 404 | 409 => true,
            500 => error.code == "settings_not_saved",
            503 => error.code == "engine_unavailable",
            _ => false,
        };
    if refused {
        return PanicCloseOutcome::Refused {
            code: error.code,
            message: error.message,
        };
    }
    let report = if (200..300).contains(&reply.status) {
        report_of(&reply.body, account, &command_id)
    } else {
        Err(format!("unexpected reply (HTTP {})", reply.status))
    };
    match report {
        Ok(report) => PanicCloseOutcome::Answered(report),
        Err(cause) => PanicCloseOutcome::Unknown { command_id, cause },
    }
}

/// The report of a reply that is the contract's and answers this command for this account.
fn report_of(body: &[u8], account: &str, command_id: &str) -> Result<PanicCloseReport, String> {
    const SHAPE: &str = "the reply is not the contract's";
    const ELSE: &str = "the reply is about another account";
    let reply: Value = serde_json::from_slice(body).map_err(|_| SHAPE)?;
    if reply["command_id"].as_str() != Some(command_id) {
        return Err("the reply is about another command".to_owned());
    }
    let accounts = reply["accounts"].as_array().ok_or(SHAPE)?;
    if accounts.len() != 1 || accounts[0].as_str() != Some(account) {
        return Err(ELSE.to_owned());
    }
    let complete = reply["complete"].as_bool().ok_or(SHAPE)?;
    let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
    let results = reply["results"].as_array().ok_or(SHAPE)?;
    // A result may come without an account. One that has it has exactly the requested text.
    if results.iter().any(|r| {
        r.get("account")
            .is_some_and(|a| a.as_str() != Some(account))
    }) {
        return Err(ELSE.to_owned());
    }
    let results = results
        .iter()
        .map(|r| CloseResult {
            account: text(&r["account"]),
            target: text(&r["target"]),
            target_id: text(&r["target_id"]),
            symbol: text(&r["symbol"]),
            outcome: text(&r["outcome"]),
            reason: r["reason"].as_str().map(str::to_owned),
            child_command_id: text(&r["child_command_id"]),
            order_command_id: r["order_command_id"].as_str().map(str::to_owned),
        })
        .collect::<Vec<_>>();
    let incomplete_accounts = match reply.get("incomplete_accounts") {
        None => Vec::new(),
        Some(entries) => entries
            .as_array()
            .ok_or(SHAPE)?
            .iter()
            .map(|entry| {
                let field = |name: &str| entry[name].as_str().map(str::to_owned);
                Some(IncompleteAccount {
                    account: field("account")?,
                    reason: field("reason")?,
                })
            })
            .collect::<Option<Vec<_>>>()
            .ok_or(SHAPE)?,
    };
    if incomplete_accounts.iter().any(|a| a.account != account) {
        return Err(ELSE.to_owned());
    }
    Ok(PanicCloseReport {
        command_id: command_id.to_owned(),
        accounts: vec![account.to_owned()],
        complete,
        reason: reply["reason"].as_str().map(str::to_owned),
        results,
        incomplete_accounts,
    })
}
