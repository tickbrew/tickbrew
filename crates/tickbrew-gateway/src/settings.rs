//! Pending owner-only settings commands. Outcomes are never inferred or resent.
use std::{collections::HashMap, sync::Mutex, time::Duration};

use axum::http::StatusCode;
use serde_json::{Value, json};
use tickbrew_proto::{GatewayMessage, encode_gateway, is_uuid};
use tokio::sync::oneshot;

use crate::{
    adapter::expires_in,
    directory::{DirAccount, Directory},
    error::ApiError,
    link::EngineLink,
    module::ExecReply,
    orders::OrderBook,
    positions::PositionBook,
};

type Answer = Result<Value, ApiError>;

#[derive(Default)]
pub(crate) struct SettingsBook {
    pending: Mutex<HashMap<String, oneshot::Sender<Answer>>>,
}

struct PendingSet<'a> {
    book: &'a SettingsBook,
    key: String,
    armed: bool,
}

impl Drop for PendingSet<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.book
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.key);
        }
    }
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
            .collect::<Result<std::collections::BTreeMap<_, _>, ApiError>>()?;
        let encode = |expires_at| {
            encode_gateway(&GatewayMessage::SetAccountSettings {
                expires_at: Some(expires_at),
                command_id: id.to_owned(),
                account: account.wire_id.clone(),
                settings: settings.clone(),
            })
            .map_err(|e| ApiError::invalid(e.to_string()))
        };
        // With the longest `expires_at` there is: what cannot be written is refused before the id is reserved.
        encode(u64::MAX)?;
        if !orders.reserve_settings(id) {
            return Err(ApiError::conflict(
                "command_id is already in use for another command",
            ));
        }
        let key = id.to_ascii_lowercase();
        let (tx, rx) = oneshot::channel();
        let mut pending_guard;
        {
            // Serialize queueing against link loss, so a queued command cannot miss its notification.
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            // Counted from here, as the wait for the answer below.
            let line = encode(expires_in(deadline))?;
            pending.insert(key.clone(), tx);
            pending_guard = PendingSet {
                book: self,
                key,
                armed: true,
            };
            if !link.send_line(line) {
                // Remove under the lock before releasing the id, so a retry cannot lose its sender.
                pending.remove(&pending_guard.key);
                pending_guard.armed = false;
                orders.release_settings(id);
                return Err(ApiError::engine_unavailable(
                    "the engine link is down; the command was not forwarded",
                ));
            }
        }
        let answer = tokio::time::timeout(deadline, rx).await;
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

    /// Inspect the already decoded wire object before CLX/orders, preserving future keys and codes.
    pub(crate) fn apply_value(
        &self,
        value: &Value,
        directory: &Directory,
        positions: &PositionBook,
    ) -> bool {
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
                // Before the reply, so a read after it sees the account's new positions list.
                if let (Some(account), Some(mode)) = (
                    directory.by_wire(account),
                    settings.get("position_mode").and_then(Value::as_str),
                ) {
                    positions.set_netting(&account.key, &account.wire_id, mode == "netting");
                }
                let Some(mut body) = directory.set_settings(account, persisted, &value["settings"])
                else {
                    if let Some(id) = id {
                        eprintln!(
                            "ignored account_settings {}: account {} is not announced",
                            tickbrew_proto::settings::diagnostic_fragment(id),
                            tickbrew_proto::settings::diagnostic_fragment(account)
                        );
                    }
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
                    "invalid_state" => ApiError::conflict(message),
                    "expired" => ApiError {
                        status: StatusCode::CONFLICT,
                        code: "expired",
                        message: message.into(),
                    },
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{access::AccessControl, module::Hub};
    use std::sync::Arc;
    use tickbrew_proto::config::EngineConfig;

    const ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a";

    fn directory() -> Directory {
        let directory = Directory::new(
            Hub::default(),
            Arc::new(AccessControl::new(HashMap::new())),
            HashMap::from([("SIM-001".into(), "alice".into())]),
        );
        for account in EngineConfig::dev().account_infos() {
            directory.announce(&account, &[]);
        }
        directory
    }

    /// The sent line without its `expires_at`, which it must carry.
    fn unexpiring(mut line: Value) -> Value {
        assert!(
            line.as_object_mut().unwrap().remove("expires_at").is_some(),
            "no expires_at: {line}"
        );
        line
    }

    #[tokio::test]
    async fn unannounced_settings_reply_is_logged_and_stays_unknown() {
        const MARKER: &str = "TICKBREW_SETTINGS_DIAGNOSTIC_CHILD";
        if std::env::var_os(MARKER).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "settings::tests::unannounced_settings_reply_is_logged_and_stays_unknown",
                    "--nocapture",
                ])
                .env(MARKER, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            let log = String::from_utf8(output.stderr).unwrap();
            assert!(
                log.contains("account_settings")
                    && log.contains(ID)
                    && log.contains("not announced"),
                "{log}"
            );
            return;
        }
        let directory = directory();
        let account = directory.by_wire("SIM-001").unwrap();
        let before = directory
            .set_settings("SIM-001", true, &json!({"warnings_confirm":"on"}))
            .unwrap();
        let link = EngineLink::detached();
        let mut commands = link.attach_for_test();
        let orders = OrderBook::new(Hub::default());
        let body = json!({"command_id":ID,"settings":{"warnings_confirm":"off"}});
        let mut request = Box::pin(link.settings().execute(
            &link,
            &orders,
            &account,
            &body,
            Duration::from_millis(20),
        ));
        tokio::select! {
            biased;
            _ = &mut request => panic!("request should await engine"),
            line = commands.recv() => assert!(line.is_some()),
        }
        assert!(link.settings().apply_value(&json!({"v":1,"type":"account_settings","command_id":ID,"account":"UNANNOUNCED","persisted":true,"settings":{"warnings_confirm":"off"}}), &directory, &PositionBook::new(Hub::default())));
        let reply = request.await.unwrap();
        assert_eq!(reply.status, StatusCode::ACCEPTED);
        assert_eq!(reply.body["state"], "unknown");
        assert_eq!(reply.body["command_id"], ID);
        assert!(commands.try_recv().is_err());
        assert_eq!(
            directory
                .set_settings("SIM-001", true, &json!({"warnings_confirm":"on"}))
                .unwrap(),
            before
        );
    }

    #[tokio::test]
    async fn legacy_warnings_is_refused_as_unknown() {
        let directory = directory();
        let account = directory.by_wire("SIM-001").unwrap();
        let link = EngineLink::detached();
        let mut commands = link.attach_for_test();
        let orders = OrderBook::new(Hub::default());
        let body = json!({"command_id":ID,"settings":{"warnings":"off"}});
        let mut request = Box::pin(link.settings().execute(
            &link,
            &orders,
            &account,
            &body,
            Duration::from_secs(2),
        ));
        let line = tokio::select! {
            biased;
            _ = &mut request => panic!("request should await engine"),
            line = commands.recv() => line.unwrap(),
        };
        let tickbrew_proto::GatewayMessage::SetAccountSettings { settings, .. } =
            tickbrew_proto::decode_gateway(&line).unwrap()
        else {
            panic!("{line}")
        };
        let (code, message) = tickbrew_proto::AccountSettings::default()
            .patched(&settings)
            .unwrap_err();
        assert_eq!(code, tickbrew_proto::ErrorCode::InvalidValue);
        assert_eq!(message, "warnings: unknown setting");
        assert!(link.settings().apply_value(
            &json!({"v":1,"type":"error","command_id":ID,"code":"invalid_value","message":message}),
            &directory,
            &PositionBook::new(Hub::default())
        ));
        let error = request.await.err().unwrap();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.code, "invalid");
        assert_eq!(error.message, "warnings: unknown setting");
        assert!(commands.try_recv().is_err());
    }

    #[tokio::test]
    async fn unqueued_set_releases_id_and_retry_is_forwarded() {
        let directory = directory();
        let account = directory.by_wire("SIM-001").unwrap();
        let link = EngineLink::detached();
        let orders = OrderBook::new(Hub::default());
        let body = json!({"command_id":ID,"settings":{"warnings_confirm":"off"}});
        let error = link
            .settings()
            .execute(&link, &orders, &account, &body, Duration::ZERO)
            .await
            .err()
            .unwrap();
        assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(error.code, "engine_unavailable");
        let mut commands = link.attach_for_test();
        let result = link
            .settings()
            .execute(&link, &orders, &account, &body, Duration::ZERO)
            .await;
        assert!(result.is_ok(), "retry must be forwarded");
        let reply = result.unwrap();
        assert_eq!(reply.status, StatusCode::ACCEPTED);
        assert_eq!(reply.body["state"], "unknown");
        assert_eq!(
            unexpiring(serde_json::from_str::<Value>(&commands.try_recv().unwrap()).unwrap()),
            json!({"v":1,"type":"set_account_settings","command_id":ID,"account":"SIM-001","settings":{"warnings_confirm":"off"}})
        );
        assert!(commands.try_recv().is_err());
        assert_eq!(
            link.settings()
                .execute(&link, &orders, &account, &body, Duration::ZERO)
                .await
                .err()
                .unwrap()
                .status,
            StatusCode::CONFLICT
        );
    }

    #[tokio::test]
    async fn dropped_set_stops_consuming_errors_but_keeps_queued_id_reserved() {
        let directory = directory();
        let account = directory.by_wire("SIM-001").unwrap();
        let link = EngineLink::detached();
        let mut commands = link.attach_for_test();
        let orders = OrderBook::new(Hub::default());
        let body = json!({"command_id":ID,"settings":{"warnings_confirm":"off"}});
        let mut request = Box::pin(link.settings().execute(
            &link,
            &orders,
            &account,
            &body,
            Duration::from_secs(60),
        ));
        tokio::select! {
            biased;
            _ = &mut request => panic!("request should await engine"),
            line = commands.recv() => assert!(line.is_some()),
        }
        drop(request);
        let error =
            json!({"v":1,"type":"error","command_id":ID,"code":"future_code","message":"late"});
        assert!(
            !link
                .settings()
                .apply_value(&error, &directory, &PositionBook::new(Hub::default())),
            "dropped request must no longer consume errors"
        );
        assert_eq!(
            link.settings()
                .execute(&link, &orders, &account, &body, Duration::ZERO)
                .await
                .err()
                .unwrap()
                .status,
            StatusCode::CONFLICT
        );
        assert!(commands.try_recv().is_err());
    }
}
