//! `adapter:`: what adapters deliver (`docs/namespace-v2.md`): listing levels, accounts with their grants, balance,
//! orders, positions, instruments and quotes. Authorization is central and by the account's canonical name.

use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use axum::http::StatusCode;
use serde_json::{Value, json};

use tickbrew_proto::{
    Custody, GatewayMessage, OrderType, PositionSide, Side, StopInMarket,
    config::{AccountConfig, Oms, UserSettings},
    encode_gateway, is_uuid,
};

use crate::{
    access::{AccessControl, Requirement, Right},
    directory::{DirAccount, Directory},
    error::ApiError,
    link::EngineLink,
    market::Market,
    module::{Caller, ExecReply, Module, Op, WatchSource},
    names::{adapter_name, decode_segment, encode_segment},
    orders::{CommandOp, Dispatched, NewOrder, OrderBook, Requested, Submitted},
    positions::{PositionBook, PositionState},
};

/// A configured account and its owner: who owns the account the engine announces under the id `id`.
#[derive(Debug, Clone)]
pub struct Account {
    pub id: String,
    pub owner: String,
    pub oms: Oms,
    pub currency: String,
}

impl Account {
    /// An account whose oms and currency the adapter reports when it announces the account (cTrader).
    pub fn owner_only(id: &str, owner: &str) -> Self {
        Self {
            id: id.to_owned(),
            owner: owner.to_owned(),
            oms: Oms::default(),
            currency: String::new(),
        }
    }

    pub fn new(config: &AccountConfig, owner: &str) -> Self {
        Self {
            id: config.id.clone(),
            owner: owner.to_owned(),
            oms: config.oms,
            currency: config.currency.clone(),
        }
    }
}

/// How many segments name an account: `<adapter>/<broker>/<environment>/<account>`.
const ACCOUNT_DEPTH: usize = 4;

/// What a path below `adapter:` addresses.
enum Target {
    /// A level above the accounts (`adapter:/`, `adapter:/cTrader`, ...), with its decoded segments.
    Level(Vec<String>),
    /// An account (the decoded name parts) and what is addressed below it.
    Account(Vec<String>, Below),
}

/// The objects below an account, owned by the kernel (`orders`, `positions`, `instruments`, `balance`).
enum Below {
    Account,
    Balance,
    Settings,
    Orders,
    Order(String),
    Positions,
    Position(String),
    Instruments,
    Instrument(String, String),
    Quotes(String, String),
}

pub struct Adapter {
    users: Vec<String>,
    /// Each user's settings, by user name.
    settings: HashMap<String, UserSettings>,
    access: Arc<AccessControl>,
    directory: Arc<Directory>,
    orders: Arc<OrderBook>,
    positions: Arc<PositionBook>,
    market: Arc<Market>,
    engine: EngineLink,
    deadline: Duration,
    clx_deadline: Duration,
}

impl Adapter {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        users: Vec<String>,
        settings: HashMap<String, UserSettings>,
        access: Arc<AccessControl>,
        directory: Arc<Directory>,
        orders: Arc<OrderBook>,
        positions: Arc<PositionBook>,
        market: Arc<Market>,
        engine: EngineLink,
        deadline: Duration,
        clx_deadline: Duration,
    ) -> Self {
        Self {
            users,
            settings,
            access,
            directory,
            orders,
            positions,
            market,
            engine,
            deadline,
            clx_deadline,
        }
    }

    /// Splits `sub` (canonical, after `/adapter`) into what it addresses, without looking anything up, so
    /// authorization never depends on whether an account exists. A path that can never name an object is `404`.
    fn split(sub: &str) -> Result<Target, ApiError> {
        let segments: Vec<String> = if sub.is_empty() {
            Vec::new()
        } else {
            sub.strip_prefix('/')
                .ok_or_else(|| ApiError::not_found("unknown adapter path"))?
                .split('/')
                .map(|s| decode_segment(s).ok_or_else(|| ApiError::invalid("invalid path segment")))
                .collect::<Result<_, _>>()?
        };
        if segments.len() < ACCOUNT_DEPTH {
            return Ok(Target::Level(segments));
        }
        let (name, tail) = segments.split_at(ACCOUNT_DEPTH);
        let below = match tail {
            [] => Below::Account,
            [g] if g == "balance" => Below::Balance,
            [g] if g == "settings" => Below::Settings,
            [g] if g == "orders" => Below::Orders,
            [g, id] if g == "orders" => Below::Order(id.clone()),
            [g] if g == "positions" => Below::Positions,
            [g, id] if g == "positions" => Below::Position(id.clone()),
            [g] if g == "instruments" => Below::Instruments,
            [g, kind, symbol] if g == "instruments" => {
                Below::Instrument(kind.clone(), symbol.clone())
            }
            [g, kind, symbol, q] if g == "instruments" && q == "quotes" => {
                Below::Quotes(kind.clone(), symbol.clone())
            }
            _ => return Err(ApiError::not_found("unknown adapter path")),
        };
        Ok(Target::Account(name.to_vec(), below))
    }

    /// Resolves the account of a parsed path. Runs after authorization only.
    fn account(&self, name: &[String]) -> Result<DirAccount, ApiError> {
        self.directory
            .by_name(name)
            .ok_or_else(|| ApiError::not_found(format!("unknown account {}", adapter_name(name))))
    }

    fn grants_json(&self, account: &DirAccount) -> Vec<Value> {
        self.access
            .grants_on(&account.access_path)
            .into_iter()
            .map(|(user, rights)| {
                json!({"user": user, "rights": rights.iter().map(|r| r.as_str()).collect::<Vec<_>>()})
            })
            .collect()
    }

    fn grant(&self, account: &DirAccount, body: &Value) -> Result<ExecReply, ApiError> {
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
        self.access.grant(&account.access_path, user, &rights);
        Ok(ExecReply {
            status: StatusCode::OK,
            body: json!({"path": account.key, "grants": self.grants_json(account)}),
        })
    }

    fn revoke(&self, account: &DirAccount, body: &Value) -> Result<ExecReply, ApiError> {
        let user = body_str(body, "user")?;
        self.access.revoke(&account.access_path, user);
        Ok(ExecReply {
            status: StatusCode::OK,
            body: json!({"path": account.key, "grants": self.grants_json(account)}),
        })
    }

    fn stop_in_market(
        &self,
        user: &str,
        account: &DirAccount,
        body: &Value,
    ) -> Result<StopInMarket, ApiError> {
        resolve_stop_in_market(&self.settings, user, &account.wire_id, body)
    }

    fn submit(
        &self,
        user: &str,
        account: &DirAccount,
        body: &Value,
    ) -> Result<ExecReply, ApiError> {
        let command_id = body_str(body, "command_id")?;
        if !is_uuid(command_id) {
            return Err(ApiError::invalid("command_id must be a UUID"));
        }
        if body.get("symbol").is_some() {
            return Err(ApiError::invalid(
                "\"symbol\" is not a field of a submit; name the instrument as \"instrument\": \"<kind>/<symbol>\"",
            ));
        }
        let (kind, symbol) = instrument_ref(body_str(body, "instrument")?)?;
        let Some(instrument) = account.instrument(&kind, &symbol) else {
            return Err(ApiError::invalid(format!(
                "unknown instrument {kind}/{}",
                encode_segment(&symbol)
            )));
        };
        let side = body_str(body, "side")?;
        if Side::parse(side).is_none() {
            return Err(ApiError::invalid("side must be \"buy\" or \"sell\""));
        }
        let order_type = body_str(body, "order_type")?;
        let Some(order_kind) = OrderType::parse(order_type) else {
            return Err(ApiError::invalid(
                "order_type must be \"market\", \"limit\", \"stop\" or \"stop_limit\"",
            ));
        };
        let quantity = body_str(body, "quantity")?;
        let price = body_opt_str(body, "price")?;
        let trigger_price = body_opt_str(body, "trigger_price")?;
        instrument
            .check_order(order_kind, quantity, price, trigger_price)
            .map_err(|e| ApiError::invalid(format!("{symbol}: {e}")))?;
        let custody = match body_opt_str(body, "custody")? {
            None => Custody::Venue,
            Some(text) => Custody::parse(text)
                .ok_or_else(|| ApiError::invalid("custody must be \"venue\" or \"local\""))?,
        };
        // The choice does not apply to an order the engine holds: it is neither resolved nor recorded.
        let stop_in_market = if custody == Custody::Local {
            if order_kind == OrderType::Market {
                return Err(ApiError::invalid("a market order cannot be held locally"));
            }
            if body_opt_str(body, "stop_in_market")?.is_some() {
                return Err(ApiError::invalid(
                    "stop_in_market does not apply to local custody",
                ));
            }
            None
        } else {
            Some(self.stop_in_market(user, account, body)?)
        };
        let new = NewOrder {
            command_id: command_id.to_owned(),
            account: account.key.clone(),
            symbol: symbol.clone(),
            kind: kind.clone(),
            side: side.to_owned(),
            order_type: order_type.to_owned(),
            quantity: quantity.to_owned(),
            price: price.map(str::to_owned),
            trigger_price: trigger_price.map(str::to_owned),
            stop_in_market,
            custody,
            closes_position: None,
        };
        // Encode before recording anything: a command that cannot be written must not become `forwarded`.
        let line = encode_gateway(&GatewayMessage::SubmitOrder {
            command_id: new.command_id.clone(),
            account: account.wire_id.clone(),
            symbol: new.symbol.clone(),
            side: new.side.clone(),
            order_type: new.order_type.clone(),
            quantity: new.quantity.clone(),
            price: new.price.clone(),
            trigger_price: new.trigger_price.clone(),
            stop_in_market: new.stop_in_market.unwrap_or_default(),
            custody: new.custody,
        })
        .map_err(|e| ApiError::invalid(format!("the command is too large for the engine: {e}")))?;
        self.forward_order(self.orders.submit(new), line)
    }

    async fn panic_close(
        &self,
        caller: &Caller,
        accounts: Vec<DirAccount>,
        body: &Value,
    ) -> Result<ExecReply, ApiError> {
        let command_id = body_str(body, "command_id")?;
        if !is_uuid(command_id) {
            return Err(ApiError::invalid("command_id must be a UUID"));
        }
        let body = self
            .engine
            .clx()
            .execute(
                &self.engine,
                &self.orders,
                &caller.user,
                command_id,
                accounts,
                self.clx_deadline,
            )
            .await?;
        Ok(ExecReply {
            status: StatusCode::OK,
            body,
        })
    }

    fn close_position(
        &self,
        account: &DirAccount,
        position_id: &str,
        body: &Value,
    ) -> Result<ExecReply, ApiError> {
        let command_id = body_str(body, "command_id")?;
        if !is_uuid(command_id) {
            return Err(ApiError::invalid("command_id must be a UUID"));
        }
        let position = self
            .positions
            .position_of_account(&account.key, position_id);
        let line = encode_gateway(&GatewayMessage::ClosePosition {
            command_id: command_id.to_owned(),
            account: account.wire_id.clone(),
            position_id: position_id.to_owned(),
        })
        .map_err(|e| ApiError::invalid(format!("the command is too large for the engine: {e}")))?;
        // A retry must still resolve after its closing order filled, even if the position is now flat.
        if let Some(existing) =
            self.orders
                .existing_submission(command_id, &account.key, Some(position_id))
        {
            return self.forward_order(existing, line);
        }
        let position = position
            .ok_or_else(|| ApiError::not_found(format!("unknown position {position_id}")))?;
        if position.state == PositionState::Closed {
            return Err(ApiError::conflict("the position is closed"));
        }
        let side = match position.side {
            PositionSide::Long => "sell",
            PositionSide::Short => "buy",
            PositionSide::Flat => return Err(ApiError::conflict("the position is flat")),
        };
        let kind = account
            .instruments
            .iter()
            .find(|i| i.symbol == position.symbol)
            .map(|i| i.kind.clone())
            .unwrap_or_default();
        let new = NewOrder {
            command_id: command_id.to_owned(),
            account: account.key.clone(),
            symbol: position.symbol,
            kind,
            side: side.to_owned(),
            order_type: "market".to_owned(),
            quantity: position.quantity,
            price: None,
            trigger_price: None,
            stop_in_market: None,
            custody: Custody::Venue,
            closes_position: Some(position_id.to_owned()),
        };
        self.forward_order(self.orders.submit(new), line)
    }

    /// A submit and a position close share forwarding, the reply and the order deadline.
    fn forward_order(&self, submitted: Submitted, line: String) -> Result<ExecReply, ApiError> {
        match submitted {
            Submitted::Duplicate(order) => Ok(ExecReply {
                status: StatusCode::OK,
                body: json!({"order": order}),
            }),
            Submitted::Conflict => Err(ApiError::conflict(
                "command_id is already in use for another command",
            )),
            Submitted::CloseInFlight => Err(ApiError::conflict(
                "another close of this position is in flight",
            )),
            Submitted::LinkDown => Err(ApiError::engine_unavailable(
                "the engine link is down; the command was not forwarded",
            )),
            Submitted::New(order) => {
                // One write, never repeated: a failed or lost write ends as `unknown`.
                self.engine.send_line(line);
                let orders = Arc::clone(&self.orders);
                let deadline = self.deadline;
                let id = order.command_id.clone();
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
        account: &DirAccount,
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
            .order_of_account(&account.key, order_command_id)
            .ok_or_else(|| ApiError::not_found(format!("unknown order {order_command_id}")))?;
        let mut stop_in_market = StopInMarket::default();
        let requested = match op {
            CommandOp::Cancel => None,
            CommandOp::Modify => {
                let kind = OrderType::parse(&order.order_type)
                    .ok_or_else(|| ApiError::invalid("the order has an unknown type"))?;
                let instrument = account
                    .instrument(&order.kind, &order.symbol)
                    .ok_or_else(|| ApiError::invalid("the order's instrument is not announced"))?;
                instrument
                    .check_modify(kind, quantity, price, trigger_price)
                    .map_err(|e| ApiError::invalid(format!("{}: {e}", order.symbol)))?;
                // The engine holds a local order: the choice does not apply, so it is not resolved (or
                // validated) and the engine is always told `reject`.
                if order.custody == Custody::Venue {
                    stop_in_market = self.stop_in_market(user, account, body)?;
                }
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
                account: account.wire_id.clone(),
                order_command_id: order.command_id.clone(),
            },
            CommandOp::Modify => GatewayMessage::ModifyOrder {
                command_id: command_id.to_owned(),
                account: account.wire_id.clone(),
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
            .dispatch(&account.key, order_command_id, op, command_id, requested)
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

/// `<kind>/<symbol>` of a submit's `"instrument"`, relative to the account: the symbol is one percent-encoded
/// segment (`cfd/BTC%2FUSD`).
fn instrument_ref(text: &str) -> Result<(String, String), ApiError> {
    let invalid = || {
        ApiError::invalid("\"instrument\" must be \"<kind>/<symbol>\", for example \"cfd/EURUSD\"")
    };
    let (kind, symbol) = text.split_once('/').ok_or_else(invalid)?;
    if kind.is_empty() || symbol.is_empty() || symbol.contains('/') {
        return Err(invalid());
    }
    let kind = decode_segment(kind).ok_or_else(invalid)?;
    let symbol = decode_segment(symbol).ok_or_else(invalid)?;
    Ok((kind, symbol))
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
impl Module for Adapter {
    fn prefix(&self) -> &'static str {
        "/adapter"
    }

    fn requirement(
        &self,
        sub: &str,
        op: Op,
        body: Option<&Value>,
    ) -> Result<Requirement, ApiError> {
        let below = match Self::split(sub)? {
            Target::Account(_, below) => below,
            Target::Level(segments) => {
                return match op {
                    Op::Read => Ok(Requirement::Public),
                    Op::Exec
                        if segments.is_empty()
                            && body.and_then(|b| b.get("op")).and_then(Value::as_str)
                                == Some("panic_close") =>
                    {
                        Ok(Requirement::Public)
                    }
                    _ => Err(ApiError::not_found("a listing level supports read only")),
                };
            }
        };
        match (op, below) {
            (Op::Read, _) => Ok(Requirement::Right(Right::Read)),
            (
                Op::Watch,
                Below::Orders
                | Below::Order(_)
                | Below::Positions
                | Below::Balance
                | Below::Settings
                | Below::Quotes(..),
            ) => Ok(Requirement::Right(Right::Read)),
            (Op::Watch, _) => Err(ApiError::not_found(
                "only orders, positions, balance, settings and quotes can be watched",
            )),
            // The op decides the right: grant and revoke are owner-only, submit needs `execute`. A wrong op for
            // the path is rejected by `exec`, after authorization.
            (Op::Exec, Below::Settings) => Ok(Requirement::Owner),
            (Op::Exec, _) => match body.and_then(|b| b.get("op")).and_then(Value::as_str) {
                Some("grant" | "revoke") => Ok(Requirement::Owner),
                Some("submit" | "cancel" | "modify" | "close" | "panic_close") => {
                    Ok(Requirement::Right(Right::Execute))
                }
                _ => Err(ApiError::invalid(
                    "op must be \"grant\", \"revoke\", \"submit\", \"cancel\", \"modify\", \"close\" or \"panic_close\"",
                )),
            },
        }
    }

    fn exec_body_rejection_is_invalid(&self, sub: &str) -> bool {
        matches!(Self::split(sub), Ok(Target::Account(_, Below::Settings)))
    }

    fn exec_precheck(&self, sub: &str) -> Option<Requirement> {
        // Every path of an account, known or not; a listing level is not an account.
        match Self::split(sub) {
            Ok(Target::Account(_, Below::Settings)) => Some(Requirement::Owner),
            Ok(Target::Account(..)) => Some(Requirement::Right(Right::Execute)),
            _ => None,
        }
    }

    async fn read(&self, caller: &Caller, sub: &str, query: &str) -> Result<Value, ApiError> {
        // Authorization already ran; `conflate_ms` belongs to a watch, whatever its value.
        if query
            .split('&')
            .any(|pair| pair.split_once('=').map_or(pair, |(k, _)| k) == "conflate_ms")
        {
            return Err(ApiError::invalid("conflate_ms applies to watch only"));
        }
        let (name, below) = match Self::split(sub)? {
            Target::Level(segments) => return Ok(self.level(caller, &segments)),
            Target::Account(name, below) => (name, below),
        };
        let account = self.account(&name)?;
        match below {
            Below::Account => {
                let mut out = json!({
                    "path": account.key, "adapter": account.adapter, "broker": account.broker,
                    "environment": account.environment, "account": account.number,
                    "owner": account.owner, "oms": account.oms, "currency": account.currency,
                });
                if account.owner == caller.user {
                    out["grants"] = Value::Array(self.grants_json(&account));
                }
                Ok(out)
            }
            Below::Settings => self
                .directory
                .settings(&account.wire_id)
                .ok_or_else(|| ApiError::not_found("no settings reported yet")),
            Below::Balance => self
                .directory
                .balance(&account.key)
                .ok_or_else(|| ApiError::not_found("no balance reported yet")),
            Below::Orders => Ok(json!({"orders": self.orders.orders_of(&account.key)})),
            Below::Positions => Ok(json!({"positions": self.positions.positions_of(&account.key)})),
            Below::Position(_) => Err(ApiError::not_found("not readable")),
            Below::Order(order_id) => match self.orders.order_of_account(&account.key, &order_id) {
                Some(order) => Ok(json!({"order": order})),
                None => Err(ApiError::not_found(format!("unknown order {order_id}"))),
            },
            Below::Instruments => Ok(json!({
                "instruments": account
                    .instruments
                    .iter()
                    .map(|i| account.instrument_entry(i))
                    .collect::<Vec<_>>()
            })),
            Below::Instrument(kind, symbol) => account
                .instrument(&kind, &symbol)
                .map(|i| account.instrument_entry(i))
                .ok_or_else(|| ApiError::not_found("unknown instrument")),
            Below::Quotes(kind, symbol) => {
                account
                    .instrument(&kind, &symbol)
                    .ok_or_else(|| ApiError::not_found("unknown instrument"))?;
                self.market
                    .last(&account.instrument_key(&kind, &symbol))
                    .ok_or_else(|| ApiError::not_found("no quote yet"))
            }
        }
    }

    async fn watch(&self, caller: &Caller, sub: &str) -> Result<WatchSource, ApiError> {
        self.watch_with_query(caller, sub, "").await
    }

    async fn watch_with_query(
        &self,
        _: &Caller,
        sub: &str,
        query: &str,
    ) -> Result<WatchSource, ApiError> {
        let Target::Account(name, below) = Self::split(sub)? else {
            return Err(ApiError::not_found("not watchable"));
        };
        let account = self.account(&name)?;
        let conflate_ms = conflate_ms(query)?;
        if conflate_ms.is_some() && !matches!(below, Below::Quotes(..)) {
            return Err(ApiError::invalid("conflate_ms applies to quotes only"));
        }
        match below {
            Below::Positions => {
                let (positions, rx) = self.positions.snapshot_and_subscribe(&account.key);
                Ok(WatchSource {
                    initial: vec![json!({"type": "snapshot", "positions": positions})],
                    rx,
                    conflate_ms: None,
                })
            }
            Below::Orders => {
                let (orders, rx) = self.orders.snapshot_and_subscribe(&account.key);
                Ok(WatchSource {
                    initial: vec![json!({"type": "snapshot", "orders": orders})],
                    rx,
                    conflate_ms: None,
                })
            }
            Below::Order(order_id) => {
                let (order, rx) = self
                    .orders
                    .order_snapshot_and_subscribe(&account.key, &order_id)
                    .ok_or_else(|| ApiError::not_found(format!("unknown order {order_id}")))?;
                Ok(WatchSource {
                    initial: vec![json!({"type": "snapshot", "order": order})],
                    rx,
                    conflate_ms: None,
                })
            }
            Below::Settings => {
                let (last, rx) = self.directory.settings_and_subscribe(&account.wire_id);
                Ok(WatchSource {
                    initial: last.into_iter().collect(),
                    rx,
                    conflate_ms: None,
                })
            }
            Below::Balance => {
                let (last, rx) = self.directory.balance_and_subscribe(&account.key);
                Ok(WatchSource {
                    initial: last.into_iter().collect(),
                    rx,
                    conflate_ms: None,
                })
            }
            Below::Quotes(kind, symbol) => {
                account
                    .instrument(&kind, &symbol)
                    .ok_or_else(|| ApiError::not_found("unknown instrument"))?;
                let mut source = self.market.watch(&account.instrument_key(&kind, &symbol));
                source.conflate_ms = conflate_ms;
                Ok(source)
            }
            _ => Err(ApiError::not_found("not watchable")),
        }
    }

    async fn exec(&self, caller: &Caller, sub: &str, body: Value) -> Result<ExecReply, ApiError> {
        let (name, below) = match Self::split(sub)? {
            Target::Account(name, below) => (name, below),
            Target::Level(segments) if segments.is_empty() && body["op"] == "panic_close" => {
                let accounts = self
                    .directory
                    .accounts()
                    .into_iter()
                    .filter(|account| {
                        self.access
                            .rights_of(&caller.user, &account.access_path)
                            .contains(&Right::Execute)
                    })
                    .collect();
                return self.panic_close(caller, accounts, &body).await;
            }
            Target::Level(_) => return Err(ApiError::not_found("not executable")),
        };
        let account = self.account(&name)?;
        match (body.get("op").and_then(Value::as_str), below) {
            (Some("panic_close"), Below::Account) => {
                self.panic_close(caller, vec![account], &body).await
            }
            (Some("set"), Below::Settings) => {
                self.engine
                    .settings()
                    .execute(
                        &self.engine,
                        &self.orders,
                        &account,
                        &body,
                        Duration::from_millis(5000),
                    )
                    .await
            }
            (Some("grant"), Below::Account) => self.grant(&account, &body),
            (Some("revoke"), Below::Account) => self.revoke(&account, &body),
            (Some("submit"), Below::Orders) => self.submit(&caller.user, &account, &body),
            (Some("close"), Below::Position(position_id)) => {
                self.close_position(&account, &position_id, &body)
            }
            (Some(op @ ("cancel" | "modify")), Below::Order(order_id)) => {
                let op = if op == "cancel" {
                    CommandOp::Cancel
                } else {
                    CommandOp::Modify
                };
                self.command(&caller.user, &account, &order_id, op, &body)
            }
            _ => Err(ApiError::invalid("this op is not available on this path")),
        }
    }
}

/// Smallest and largest `conflate_ms`.
const CONFLATE_MS: std::ops::RangeInclusive<u64> = 10..=10_000;

/// The `conflate_ms` of a watch query: absent is a raw watch; present it is an integer within [`CONFLATE_MS`]
/// (digits only: no sign, fraction or exponent) given once. Other parameters are not looked at.
fn conflate_ms(query: &str) -> Result<Option<u64>, ApiError> {
    let invalid = || ApiError::invalid("conflate_ms must be an integer from 10 to 10000");
    let mut found = None;
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if key != "conflate_ms" {
            continue;
        }
        if found.is_some() {
            return Err(invalid());
        }
        let ms = (!value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()))
            .then(|| value.parse::<u64>().ok())
            .flatten()
            .filter(|ms| CONFLATE_MS.contains(ms))
            .ok_or_else(invalid)?;
        found = Some(ms);
    }
    Ok(found)
}

impl Adapter {
    /// A listing level: the names one step below `segments` that lead to an account the caller can read.
    fn level(&self, caller: &Caller, segments: &[String]) -> Value {
        let mut children: Vec<(String, String)> = Vec::new();
        for account in self.directory.accounts() {
            let readable = self
                .access
                .rights_of(&caller.user, &account.access_path)
                .contains(&Right::Read);
            let parts = account.parts();
            if !readable || !segments.iter().zip(parts).all(|(s, p)| s == p) {
                continue;
            }
            let name = parts[segments.len()].to_owned();
            if children.iter().all(|(n, _)| *n != name) {
                let mut path: Vec<&str> = segments.iter().map(String::as_str).collect();
                path.push(&name);
                children.push((name.clone(), adapter_name(&path)));
            }
        }
        children.sort();
        json!({
            "path": adapter_name(segments),
            "children": children
                .into_iter()
                .map(|(name, path)| json!({"name": name, "path": path}))
                .collect::<Vec<_>>(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::module::Hub;
    use tickbrew_proto::{AccountInfo, EngineMessage, PositionEventKind, decode_engine};

    #[tokio::test]
    async fn close_retries_resolve_the_command_id_before_the_closed_position() {
        const ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";
        const NEW_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02";
        const ACCOUNT: &str = "adapter:/sim/TickBrew/sim/SIM-001";
        const PATH: &str = "/sim/TickBrew/sim/SIM-001/positions/P-1";
        let hub = Hub::default();
        let access = Arc::new(AccessControl::new(HashMap::new()));
        let directory = Arc::new(Directory::new(
            hub.clone(),
            access.clone(),
            HashMap::from([("SIM-001".into(), "alice".into())]),
        ));
        directory.announce(
            &AccountInfo {
                account: "SIM-001".into(),
                adapter: "sim".into(),
                broker: "TickBrew".into(),
                environment: "sim".into(),
                number: "SIM-001".into(),
                oms: "netting".into(),
                currency: "USD".into(),
            },
            &[],
        );
        let orders = Arc::new(OrderBook::new(hub.clone()));
        orders.set_link_up();
        let positions = Arc::new(PositionBook::new(hub.clone()));
        let adapter = Adapter::new(
            vec!["alice".into()],
            HashMap::new(),
            access,
            directory,
            orders.clone(),
            positions.clone(),
            Arc::new(Market::new(hub)),
            EngineLink::detached(),
            Duration::from_secs(3),
            Duration::from_secs(21),
        );
        let caller = Caller {
            user: "alice".into(),
        };
        let position_event = |id: &str, event: PositionEventKind| {
            let closed = event == PositionEventKind::Closed;
            EngineMessage::PositionEvent {
                virtual_id: None,
                event,
                account: ACCOUNT.into(),
                symbol: "SYN".into(),
                position_id: id.into(),
                side: if closed {
                    PositionSide::Flat
                } else {
                    PositionSide::Long
                },
                quantity: if closed { "0" } else { "2" }.into(),
                avg_px_open: "100.25".into(),
                avg_px_close: closed.then(|| "100.00".into()),
                realized_pnl: "0.00".into(),
                currency: "USD".into(),
                ts_opened: 10,
                ts_closed: closed.then_some(30),
                ts_event: 30,
                ts_init: 30,
            }
        };
        let body = |id: &str| json!({"op":"close", "command_id":id});
        positions.apply_engine(&position_event("P-1", PositionEventKind::Opened));
        let first = adapter.exec(&caller, PATH, body(ID)).await.unwrap();
        assert_eq!(first.status, StatusCode::ACCEPTED);
        assert_eq!(first.body["order"]["state"], "forwarded");
        assert_eq!(first.body["order"]["closes_position"], "P-1");
        orders.apply_engine(&decode_engine(&format!(r#"{{"v":1,"type":"order_event","event":"filled","status":"filled","command_id":"{ID}","account":"SIM-001","symbol":"SYN","client_order_id":"O-1","filled_qty":"2","ts_event":20,"ts_init":20}}"#)).unwrap());
        positions.apply_engine(&position_event("P-1", PositionEventKind::Closed));
        positions.apply_engine(&position_event("P-2", PositionEventKind::Closed));
        let retry = adapter
            .exec(&caller, PATH, body(&ID.to_uppercase()))
            .await
            .unwrap();
        assert_eq!(retry.status, StatusCode::OK);
        assert_eq!(retry.body["order"]["state"], "filled");
        assert_eq!(retry.body["order"]["command_id"], ID);
        assert_eq!(
            retry.body,
            adapter
                .read(
                    &caller,
                    &format!("/sim/TickBrew/sim/SIM-001/orders/{ID}"),
                    ""
                )
                .await
                .unwrap()
        );
        let conflict = adapter
            .exec(&caller, "/sim/TickBrew/sim/SIM-001/positions/P-2", body(ID))
            .await
            .err()
            .expect("conflicting command id");
        assert_eq!(
            (conflict.status, conflict.code),
            (StatusCode::CONFLICT, "conflict")
        );
        assert!(
            conflict.message.contains("command_id"),
            "{}",
            conflict.message
        );
        let closed = adapter
            .exec(&caller, PATH, body(NEW_ID))
            .await
            .err()
            .expect("closed position");
        assert_eq!(
            (closed.status, closed.code),
            (StatusCode::CONFLICT, "conflict")
        );
        assert!(closed.message.contains("closed"), "{}", closed.message);
        assert_eq!(orders.orders_of(ACCOUNT).len(), 1);
    }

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
