//! `/accounts`: account listing, grants, and per-account orders (read, watch, submit).

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use axum::http::StatusCode;
use serde_json::{Value, json};
use std::collections::HashMap;

use tickbrew_proto::{
    GatewayMessage, OrderType, Side, StopInMarket,
    config::{AccountConfig, InstrumentConfig, Oms, UserSettings},
    encode_gateway, is_uuid,
};

use crate::{
    access::{AccessControl, Requirement, Right},
    error::ApiError,
    link::EngineLink,
    module::{Caller, ExecReply, Module, Op, WatchSource},
    orders::{CommandOp, Dispatched, NewOrder, OrderBook, Requested, Submitted},
    positions::PositionBook,
};

/// A configured account, its owner and how it handles positions.
#[derive(Debug, Clone)]
pub struct Account {
    pub id: String,
    pub owner: String,
    pub oms: Oms,
    pub currency: String,
}

impl Account {
    pub fn new(config: &AccountConfig, owner: &str) -> Self {
        Self {
            id: config.id.clone(),
            owner: owner.to_owned(),
            oms: config.oms,
            currency: config.currency.clone(),
        }
    }
}

pub struct Accounts {
    accounts: Vec<Account>,
    users: Vec<String>,
    /// Each user's settings, by user name.
    settings: HashMap<String, UserSettings>,
    access: Arc<AccessControl>,
    orders: Arc<OrderBook>,
    positions: Arc<PositionBook>,
    engine: EngineLink,
    instruments: Vec<InstrumentConfig>,
    deadline: Duration,
}

impl Accounts {
    pub fn new(
        accounts: Vec<Account>,
        users: Vec<String>,
        settings: HashMap<String, UserSettings>,
        access: Arc<AccessControl>,
        orders: Arc<OrderBook>,
        positions: Arc<PositionBook>,
        engine: EngineLink,
        instruments: Vec<InstrumentConfig>,
        deadline: Duration,
    ) -> Self {
        Self {
            accounts,
            users,
            settings,
            access,
            orders,
            positions,
            engine,
            instruments,
            deadline,
        }
    }

    fn account(&self, id: &str) -> Result<&Account, ApiError> {
        self.accounts
            .iter()
            .find(|a| a.id == id)
            .ok_or_else(|| ApiError::not_found(format!("unknown account {id}")))
    }

    /// Splits `sub` into the account id and the remainder (`""`, `"orders"`, `"orders/<order command_id>"` or
    /// `"positions"`) without looking the account up,
    /// so authorization never depends on whether the id exists.
    fn split(sub: &str) -> Result<(Option<&str>, &str), ApiError> {
        if sub.is_empty() {
            return Ok((None, ""));
        }
        let rest = sub.strip_prefix('/').unwrap_or("");
        let (id, tail) = rest.split_once('/').unwrap_or((rest, ""));
        match tail {
            "" | "orders" | "positions" => Ok((Some(id), tail)),
            t if t
                .strip_prefix("orders/")
                .is_some_and(|o| !o.is_empty() && !o.contains('/')) =>
            {
                Ok((Some(id), tail))
            }
            _ => Err(ApiError::not_found("unknown accounts path")),
        }
    }

    /// Like [`Self::split`], then resolves the account. Runs after authorization only.
    fn parse<'a>(&self, sub: &'a str) -> Result<(Option<&Account>, &'a str), ApiError> {
        let (id, tail) = Self::split(sub)?;
        let account = id.map(|id| self.account(id)).transpose()?;
        Ok((account, tail))
    }

    fn path(account: &Account) -> String {
        format!("/accounts/{}", account.id)
    }

    fn grants_json(&self, account: &Account) -> Vec<Value> {
        self.access
            .grants_on(&Self::path(account))
            .into_iter()
            .map(|(user, rights)| {
                json!({"user": user, "rights": rights.iter().map(|r| r.as_str()).collect::<Vec<_>>()})
            })
            .collect()
    }

    fn grant(&self, account: &Account, body: &Value) -> Result<ExecReply, ApiError> {
        let user = body_str(body, "user")?;
        if !self.users.iter().any(|u| u == user) {
            return Err(ApiError::invalid(format!("unknown user {user:?}")));
        }
        if user == account.owner {
            return Err(ApiError::invalid("the owner already holds every right"));
        }
        let names = body
            .get("rights")
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
            .ok_or_else(|| ApiError::invalid("\"rights\" must be a non-empty array"))?;
        let mut rights = Vec::new();
        for name in names {
            let right = name
                .as_str()
                .and_then(Right::parse)
                .ok_or_else(|| ApiError::invalid(format!("unknown right {name}")))?;
            if right != Right::Read {
                return Err(ApiError::grant_not_supported(
                    "only \"read\" can be granted on accounts in v1",
                ));
            }
            rights.push(right);
        }
        self.access.grant(&Self::path(account), user, &rights);
        Ok(ExecReply {
            status: StatusCode::OK,
            body: json!({"account": account.id, "grants": self.grants_json(account)}),
        })
    }

    fn revoke(&self, account: &Account, body: &Value) -> Result<ExecReply, ApiError> {
        let user = body_str(body, "user")?;
        self.access.revoke(&Self::path(account), user);
        Ok(ExecReply {
            status: StatusCode::OK,
            body: json!({"account": account.id, "grants": self.grants_json(account)}),
        })
    }

    fn stop_in_market(
        &self,
        user: &str,
        account: &Account,
        body: &Value,
    ) -> Result<StopInMarket, ApiError> {
        resolve_stop_in_market(&self.settings, user, &account.id, body)
    }

    fn submit(&self, user: &str, account: &Account, body: &Value) -> Result<ExecReply, ApiError> {
        let command_id = body_str(body, "command_id")?;
        if !is_uuid(command_id) {
            return Err(ApiError::invalid("command_id must be a UUID"));
        }
        let symbol = body_str(body, "symbol")?;
        let Some(instrument) = self.instruments.iter().find(|i| i.symbol == symbol) else {
            return Err(ApiError::invalid(format!("unknown symbol {symbol:?}")));
        };
        let side = body_str(body, "side")?;
        if Side::parse(side).is_none() {
            return Err(ApiError::invalid("side must be \"buy\" or \"sell\""));
        }
        let order_type = body_str(body, "order_type")?;
        let Some(kind) = OrderType::parse(order_type) else {
            return Err(ApiError::invalid(
                "order_type must be \"market\", \"limit\", \"stop\" or \"stop_limit\"",
            ));
        };
        let quantity = body_str(body, "quantity")?;
        let price = body_opt_str(body, "price")?;
        let trigger_price = body_opt_str(body, "trigger_price")?;
        instrument
            .check_order(kind, quantity, price, trigger_price)
            .map_err(|e| ApiError::invalid(format!("{symbol}: {e}")))?;
        let stop_in_market = self.stop_in_market(user, account, body)?;
        let new = NewOrder {
            command_id: command_id.to_owned(),
            account: account.id.clone(),
            symbol: symbol.to_owned(),
            side: side.to_owned(),
            order_type: order_type.to_owned(),
            quantity: quantity.to_owned(),
            price: price.map(str::to_owned),
            trigger_price: trigger_price.map(str::to_owned),
            stop_in_market,
        };
        // Encode before recording anything: a command that cannot be written must not become `forwarded`.
        let line = encode_gateway(&GatewayMessage::SubmitOrder {
            command_id: new.command_id.clone(),
            account: new.account.clone(),
            symbol: new.symbol.clone(),
            side: new.side.clone(),
            order_type: new.order_type.clone(),
            quantity: new.quantity.clone(),
            price: new.price.clone(),
            trigger_price: new.trigger_price.clone(),
            stop_in_market: new.stop_in_market,
        })
        .map_err(|e| ApiError::invalid(format!("the command is too large for the engine: {e}")))?;
        match self.orders.submit(new.clone()) {
            Submitted::Duplicate(order) => Ok(ExecReply {
                status: StatusCode::OK,
                body: json!({"order": order}),
            }),
            Submitted::Conflict => Err(ApiError::conflict(
                "command_id is already in use for another command",
            )),
            Submitted::LinkDown => Err(ApiError::engine_unavailable(
                "the engine link is down; the command was not forwarded",
            )),
            Submitted::New(order) => {
                // One write, never repeated: a failed or lost write ends as `unknown`.
                self.engine.send_line(line);
                let orders = Arc::clone(&self.orders);
                let deadline = self.deadline;
                let id = new.command_id;
                tokio::spawn(async move {
                    tokio::time::sleep(deadline).await;
                    orders.deadline_expired(&id);
                });
                Ok(ExecReply {
                    status: StatusCode::ACCEPTED,
                    body: json!({"order": order}),
                })
            }
        }
    }

    /// A cancel or modify of the order this account submitted with `order_command_id`. Order of checks: the body
    /// shape (`400`), the order (`404`), the modify fields against the order's type (`400`), then the
    /// command id and the order's state under one lock (`200`, `409`), then the engine link (`503`).
    fn command(
        &self,
        user: &str,
        account: &Account,
        order_command_id: &str,
        op: CommandOp,
        body: &Value,
    ) -> Result<ExecReply, ApiError> {
        let command_id = body_str(body, "command_id")?;
        if !is_uuid(command_id) {
            return Err(ApiError::invalid("command_id must be a UUID"));
        }
        let quantity = body_opt_str(body, "quantity")?;
        let price = body_opt_str(body, "price")?;
        let trigger_price = body_opt_str(body, "trigger_price")?;
        let order = self
            .orders
            .order_of_account(&account.id, order_command_id)
            .ok_or_else(|| ApiError::not_found(format!("unknown order {order_command_id}")))?;
        let mut stop_in_market = StopInMarket::default();
        let requested = match op {
            CommandOp::Cancel => None,
            CommandOp::Modify => {
                let kind = OrderType::parse(&order.order_type)
                    .ok_or_else(|| ApiError::invalid("the order has an unknown type"))?;
                let instrument = self
                    .instruments
                    .iter()
                    .find(|i| i.symbol == order.symbol)
                    .ok_or_else(|| ApiError::invalid("the order's symbol is not configured"))?;
                instrument
                    .check_modify(kind, quantity, price, trigger_price)
                    .map_err(|e| ApiError::invalid(format!("{}: {e}", order.symbol)))?;
                stop_in_market = self.stop_in_market(user, account, body)?;
                Some(Requested {
                    quantity: quantity.map(str::to_owned),
                    price: price.map(str::to_owned),
                    trigger_price: trigger_price.map(str::to_owned),
                    stop_in_market,
                })
            }
        };
        let message = match op {
            CommandOp::Cancel => GatewayMessage::CancelOrder {
                command_id: command_id.to_owned(),
                account: account.id.clone(),
                order_command_id: order.command_id.clone(),
            },
            CommandOp::Modify => GatewayMessage::ModifyOrder {
                command_id: command_id.to_owned(),
                account: account.id.clone(),
                order_command_id: order.command_id.clone(),
                quantity: quantity.map(str::to_owned),
                price: price.map(str::to_owned),
                trigger_price: trigger_price.map(str::to_owned),
                stop_in_market,
            },
        };
        let line = encode_gateway(&message).map_err(|e| {
            ApiError::invalid(format!("the command is too large for the engine: {e}"))
        })?;
        match self
            .orders
            .dispatch(&account.id, order_command_id, op, command_id, requested)
        {
            Dispatched::Duplicate(order, command) => Ok(ExecReply {
                status: StatusCode::OK,
                body: json!({"order": order, "command": command}),
            }),
            Dispatched::Conflict => Err(ApiError::conflict(
                "command_id is already in use for another command",
            )),
            Dispatched::NotFound => Err(ApiError::not_found(format!(
                "unknown order {order_command_id}"
            ))),
            Dispatched::Refused(why) => Err(ApiError::conflict(why)),
            Dispatched::LinkDown => Err(ApiError::engine_unavailable(
                "the engine link is down; the command was not forwarded",
            )),
            Dispatched::New(order, command) => {
                self.engine.send_line(line);
                let orders = Arc::clone(&self.orders);
                let deadline = self.deadline;
                let id = command_id.to_owned();
                tokio::spawn(async move {
                    tokio::time::sleep(deadline).await;
                    orders.command_deadline_expired(&id);
                });
                Ok(ExecReply {
                    status: StatusCode::ACCEPTED,
                    body: json!({"order": order, "command": command}),
                })
            }
        }
    }
}

/// The `stop_in_market` that applies to a command of `user` on `account`: the request's optional field (`400`
/// `invalid` when it is not `"reject"` or `"market"`), the user's override for the account, the user's global
/// choice, then `reject`. `user` is the authenticated caller, also when acting on another owner's account.
fn resolve_stop_in_market(
    settings: &HashMap<String, UserSettings>,
    user: &str,
    account: &str,
    body: &Value,
) -> Result<StopInMarket, ApiError> {
    let requested = body_opt_str(body, "stop_in_market")?
        .map(|v| {
            StopInMarket::parse(v)
                .ok_or_else(|| ApiError::invalid("stop_in_market must be \"reject\" or \"market\""))
        })
        .transpose()?;
    Ok(settings
        .get(user)
        .map_or(requested.unwrap_or_default(), |s| {
            s.resolve_stop_in_market(account, requested)
        }))
}

/// An optional string field: absent and `null` are the same; any other non-string value is invalid.
fn body_opt_str<'a>(body: &'a Value, key: &str) -> Result<Option<&'a str>, ApiError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => Err(ApiError::invalid(format!("\"{key}\" must be a string"))),
    }
}

fn body_str<'a>(body: &'a Value, key: &str) -> Result<&'a str, ApiError> {
    body.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::invalid(format!("\"{key}\" must be a string")))
}

#[async_trait]
impl Module for Accounts {
    fn prefix(&self) -> &'static str {
        "/accounts"
    }

    fn requirement(
        &self,
        sub: &str,
        op: Op,
        body: Option<&Value>,
    ) -> Result<Requirement, ApiError> {
        let (id, tail) = Self::split(sub)?;
        let Some(_) = id else {
            // The listing is filtered per caller by `read`.
            return match op {
                Op::Read => Ok(Requirement::Public),
                _ => Err(ApiError::not_found("the listing supports read only")),
            };
        };
        match (op, tail) {
            (Op::Read, _) => Ok(Requirement::Right(Right::Read)),
            (Op::Watch, "orders" | "positions") => Ok(Requirement::Right(Right::Read)),
            (Op::Watch, _) => Err(ApiError::not_found(
                "only /orders and /positions can be watched",
            )),
            // The op decides the right: grant and revoke are owner-only, submit needs `execute`. A wrong op for
            // the path is rejected by `exec`, after authorization.
            (Op::Exec, _) => match body.and_then(|b| b.get("op")).and_then(Value::as_str) {
                Some("grant" | "revoke") => Ok(Requirement::Owner),
                Some("submit" | "cancel" | "modify") => Ok(Requirement::Right(Right::Execute)),
                _ => Err(ApiError::invalid(
                    "op must be \"grant\", \"revoke\", \"submit\", \"cancel\" or \"modify\"",
                )),
            },
        }
    }

    fn exec_precheck(&self, sub: &str) -> Option<Requirement> {
        // Every path under `/accounts/<id>`, known id or not; the bare listing is not an account.
        (!sub.is_empty()).then_some(Requirement::Right(Right::Execute))
    }

    async fn read(&self, caller: &Caller, sub: &str) -> Result<Value, ApiError> {
        let (account, tail) = self.parse(sub)?;
        let Some(account) = account else {
            let list: Vec<Value> = self
                .accounts
                .iter()
                .filter_map(|a| {
                    let rights = self.access.rights_of(&caller.user, &Self::path(a));
                    rights.contains(&Right::Read).then(|| {
                        json!({
                            "account": a.id, "owner": a.owner,
                            "rights": rights.iter().map(|r| r.as_str()).collect::<Vec<_>>(),
                        })
                    })
                })
                .collect();
            return Ok(json!({"accounts": list}));
        };
        if tail == "orders" {
            return Ok(json!({"orders": self.orders.orders_of(&account.id)}));
        }
        if tail == "positions" {
            return Ok(json!({"positions": self.positions.positions_of(&account.id)}));
        }
        if let Some(order_id) = tail.strip_prefix("orders/") {
            return match self.orders.order_of_account(&account.id, order_id) {
                Some(order) => Ok(json!({"order": order})),
                None => Err(ApiError::not_found(format!("unknown order {order_id}"))),
            };
        }
        let mut out = json!({
            "account": account.id, "owner": account.owner,
            "oms": account.oms.as_str(), "currency": account.currency,
        });
        if account.owner == caller.user {
            out["grants"] = Value::Array(self.grants_json(account));
        }
        Ok(out)
    }

    async fn watch(&self, _: &Caller, sub: &str) -> Result<WatchSource, ApiError> {
        let (account, tail) = self.parse(sub)?;
        let account = account.ok_or_else(|| ApiError::not_found("not watchable"))?;
        if tail == "positions" {
            let (positions, rx) = self.positions.snapshot_and_subscribe(&account.id);
            return Ok(WatchSource {
                initial: vec![json!({"type": "snapshot", "positions": positions})],
                rx,
            });
        }
        let (orders, rx) = self.orders.snapshot_and_subscribe(&account.id);
        Ok(WatchSource {
            initial: vec![json!({"type": "snapshot", "orders": orders})],
            rx,
        })
    }

    async fn exec(&self, caller: &Caller, sub: &str, body: Value) -> Result<ExecReply, ApiError> {
        let (account, tail) = self.parse(sub)?;
        let account = account.ok_or_else(|| ApiError::not_found("not executable"))?;
        match (body.get("op").and_then(Value::as_str), tail) {
            (Some("grant"), "") => self.grant(account, &body),
            (Some("revoke"), "") => self.revoke(account, &body),
            (Some("submit"), "orders") => self.submit(&caller.user, account, &body),
            (Some(op @ ("cancel" | "modify")), t) if t.starts_with("orders/") => {
                let op = if op == "cancel" {
                    CommandOp::Cancel
                } else {
                    CommandOp::Modify
                };
                self.command(&caller.user, account, &t["orders/".len()..], op, &body)
            }
            _ => Err(ApiError::invalid("this op is not available on this path")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> HashMap<String, UserSettings> {
        let parse = |text: &str| serde_json::from_str::<UserSettings>(text).unwrap();
        HashMap::from([
            // carol: global market, SIM-002 stays reject.
            (
                "carol".to_owned(),
                parse(
                    r#"{"stop_in_market":"market","accounts":{"SIM-002":{"stop_in_market":"reject"}}}"#,
                ),
            ),
            // dan: nothing global, SIM-003 market.
            (
                "dan".to_owned(),
                parse(r#"{"accounts":{"SIM-003":{"stop_in_market":"market"}}}"#),
            ),
            ("erin".to_owned(), UserSettings::default()),
        ])
    }

    fn resolve(user: &str, account: &str, body: Value) -> Result<StopInMarket, ApiError> {
        resolve_stop_in_market(&settings(), user, account, &body)
    }

    #[test]
    fn the_request_beats_the_account_override_which_beats_the_global_choice_which_beats_reject() {
        use StopInMarket::{Market, Reject};
        let none = json!({});
        assert_eq!(
            resolve("carol", "SIM-001", none.clone()).unwrap(),
            Market,
            "global"
        );
        assert_eq!(
            resolve("carol", "SIM-002", none.clone()).unwrap(),
            Reject,
            "override"
        );
        assert_eq!(
            resolve("carol", "SIM-002", json!({"stop_in_market":"market"})).unwrap(),
            Market,
            "request over override"
        );
        assert_eq!(
            resolve("carol", "SIM-001", json!({"stop_in_market":"reject"})).unwrap(),
            Reject,
            "request over global"
        );
        assert_eq!(
            resolve("dan", "SIM-001", none.clone()).unwrap(),
            Reject,
            "default"
        );
        assert_eq!(resolve("dan", "SIM-003", none.clone()).unwrap(), Market);
        assert_eq!(resolve("erin", "SIM-003", none.clone()).unwrap(), Reject);
        assert_eq!(
            resolve("erin", "SIM-003", json!({"stop_in_market":null})).unwrap(),
            Reject,
            "null is absent"
        );
    }

    #[test]
    fn a_grantee_acting_on_another_owners_account_uses_the_grantees_own_settings() {
        use StopInMarket::{Market, Reject};
        // SIM-002 belongs to carol (override: reject); dan acting on it gets dan's settings, not carol's.
        assert_eq!(resolve("carol", "SIM-002", json!({})).unwrap(), Reject);
        assert_eq!(
            resolve("dan", "SIM-002", json!({})).unwrap(),
            Reject,
            "dan's default"
        );
        // SIM-003 is dan's override; carol acting there gets her global choice.
        assert_eq!(resolve("dan", "SIM-003", json!({})).unwrap(), Market);
        assert_eq!(
            resolve("carol", "SIM-003", json!({})).unwrap(),
            Market,
            "carol's global"
        );
        assert_eq!(resolve("erin", "SIM-003", json!({})).unwrap(), Reject);
    }

    #[test]
    fn an_invalid_request_value_is_400_invalid() {
        for bad in [
            json!("convert"),
            json!("Market"),
            json!(""),
            json!(true),
            json!(1),
            json!([]),
        ] {
            let err = resolve("carol", "SIM-001", json!({"stop_in_market": bad})).unwrap_err();
            assert_eq!(
                (err.status, err.code),
                (StatusCode::BAD_REQUEST, "invalid"),
                "{bad}"
            );
        }
    }
}
