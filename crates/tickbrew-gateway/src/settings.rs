//! Pending owner-only settings commands. Outcomes are never inferred or resent.
use std::{collections::HashMap, sync::Mutex, time::Duration};

use axum::http::StatusCode;
use serde_json::{Value, json};
use tickbrew_proto::{GatewayMessage, MAX_LINE_BYTES, encode_gateway, is_uuid};
use tokio::sync::oneshot;

use crate::{
    directory::{DirAccount, Directory},
    error::ApiError,
    link::EngineLink,
    module::ExecReply,
    orders::OrderBook,
};

type Answer = Result<Value, ApiError>;

#[derive(Default)]
pub(crate) struct SettingsBook {
    pending: Mutex<HashMap<String, oneshot::Sender<Answer>>>,
}

impl SettingsBook {
    pub(crate) async fn execute(
        &self,
        link: &EngineLink,
        orders: &OrderBook,
        account: &DirAccount,
        body: &Value,
        deadline: Duration,
    ) -> Result<ExecReply, ApiError> {
        let id = body
            .get("command_id")
            .and_then(Value::as_str)
            .filter(|id| is_uuid(id))
            .ok_or_else(|| ApiError::invalid("command_id must be a UUID"))?;
        let settings = body
            .get("settings")
            .and_then(Value::as_object)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ApiError::invalid("settings must be a non-empty object of strings"))?;
        let settings = settings
            .iter()
            .map(|(k, v)| {
                v.as_str()
                    .map(|v| (k.clone(), v.to_owned()))
                    .ok_or_else(|| ApiError::invalid("settings values must be strings"))
            })
            .collect::<Result<_, _>>()?;
        let line = encode_gateway(&GatewayMessage::SetAccountSettings {
            command_id: id.to_owned(),
            account: account.wire_id.clone(),
            settings,
        })
        .map_err(|e| ApiError::invalid(e.to_string()))?;
        if line.len() > MAX_LINE_BYTES {
            return Err(ApiError::invalid("command exceeds the engine line limit"));
        }
        if !orders.reserve_settings(id) {
            return Err(ApiError::conflict(
                "command_id is already in use for another command",
            ));
        }
        let key = id.to_ascii_lowercase();
        let (tx, rx) = oneshot::channel();
        {
            // Serialize queueing against link loss, so a queued command cannot miss its notification.
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending.insert(key.clone(), tx);
            if !link.send_line(line) {
                pending.remove(&key);
                return Err(ApiError::engine_unavailable(
                    "the engine link is down; the command was not forwarded",
                ));
            }
        }
        let answer = tokio::time::timeout(deadline, rx).await;
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        match answer {
            Ok(Ok(answer)) => Ok(ExecReply {
                status: StatusCode::OK,
                body: answer?,
            }),
            _ => Ok(ExecReply {
                status: StatusCode::ACCEPTED,
                body: json!({
                    "command_id":id,"state":"unknown","path":account.key,
                    "reason":"no answer from the engine; nothing was resent"
                }),
            }),
        }
    }

    pub(crate) fn link_lost(&self) {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// Inspect the wire object before typed decoding, preserving future setting keys and error codes.
    /// The link's line reader already enforces the protocol size limit.
    pub(crate) fn apply_line(&self, line: &str, directory: &Directory) -> bool {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return false;
        };
        if value["v"] != 1 {
            return false;
        }
        let id = value.get("command_id").and_then(Value::as_str);
        match value["type"].as_str() {
            Some("account_settings") => {
                let (Some(account), Some(persisted), Some(settings)) = (
                    value["account"].as_str(),
                    value["persisted"].as_bool(),
                    value["settings"].as_object(),
                ) else {
                    return true;
                };
                if !settings.values().all(Value::is_string) {
                    return true;
                }
                let Some(mut body) = directory.set_settings(account, persisted, &value["settings"])
                else {
                    return true;
                };
                if let Some(id) = id {
                    body["command_id"] = json!(id);
                    self.complete(id, Ok(body));
                }
                true
            }
            Some("error") => {
                let (Some(id), Some(code), Some(message)) =
                    (id, value["code"].as_str(), value["message"].as_str())
                else {
                    return false;
                };
                let error = match code {
                    "unknown_account" => ApiError::not_found(message),
                    "settings_not_saved" => ApiError {
                        status: StatusCode::INTERNAL_SERVER_ERROR,
                        code: "settings_not_saved",
                        message: message.into(),
                    },
                    _ => ApiError::invalid(message),
                };
                self.complete(id, Err(error))
            }
            _ => false,
        }
    }

    fn complete(&self, id: &str, answer: Answer) -> bool {
        if let Some(tx) = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id.to_ascii_lowercase())
        {
            let _ = tx.send(answer);
            true
        } else {
            false
        }
    }
}
