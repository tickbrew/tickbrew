//! `adapter:`: what adapters deliver (`docs/namespace-v2.md`): listing levels, accounts with their grants, balance,
//! orders, positions, instruments and quotes. Authorization is central and by the account's canonical name.

use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use axum::http::StatusCode;
use serde_json::{Value, json};

use tickbrew_proto::{
    Custody, GatewayMessage, OrderType, PositionSide, Side, StopInMarket,
    config::{AccountConfig, Oms, UserSettings},
    encode_gateway, host_clock_ns, is_uuid,
};

use crate::{
    access::{AccessControl, Requirement, Right},
    directory::{DirAccount, Directory},
    error::ApiError,
    external_orders::{CancelDispatched, ExternalOrderBook},
    link::{EngineLink, ReadQueryError, ReadQueryOutcome},
    market::Market,
    module::{Caller, ExecReply, Module, Op, WatchSource},
    names::{adapter_name, decode_segment, encode_segment},
    orders::{
        CommandOp, Dispatched, NewOrder, OrderBook, Requested, Submitted, VirtualTarget,
        schedule_deadline,
    },
    positions::{PositionBook, PositionState, VirtualRecordState},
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

/// Every `virtual_id` starts with it, and no real position id does.
const VIRTUAL_PREFIX: &str = "virtual-";

/// How many segments name an account: `<adapter>/<broker>/<environment>/<account>`.
const ACCOUNT_DEPTH: usize = 4;

/// What a path below `adapter:` addresses.
enum Target {
    /// A level above the accounts (`adapter:/`, `adapter:/cTrader`, ...), with its decoded segments.
    Level(Vec<String>),
    /// An account (the decoded name parts) and what is addressed below it.
    Account(Vec<String>, Below),
}

/// The objects below an account, owned by the kernel (`orders`, `positions`, `instruments`, `balance`, `link`).
enum Below {
    Account,
    Balance,
    Link,
    Settings,
    Orders,
    Order(String),
    ExternalOrders,
    ExternalOrder(String),
    Positions,
    Position(String),
    RawPositions,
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
    external_orders: Arc<ExternalOrderBook>,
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
        external_orders: Arc<ExternalOrderBook>,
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
            external_orders,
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
            [g] if g == "link" => Below::Link,
            [g] if g == "settings" => Below::Settings,
            [g] if g == "orders" => Below::Orders,
            [g, id] if g == "orders" => Below::Order(id.clone()),
            [g] if g == "external_orders" => Below::ExternalOrders,
            [g, id] if g == "external_orders" => Below::ExternalOrder(id.clone()),
            [g] if g == "positions" => Below::Positions,
            [g, id] if g == "positions" => Below::Position(id.clone()),
            [g] if g == "raw_positions" => Below::RawPositions,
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
        let message = GatewayMessage::SubmitOrder {
            expires_at: None,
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
        };
        self.forward_order(|| self.orders.submit(new), message)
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
        let message = GatewayMessage::ClosePosition {
            expires_at: None,
            command_id: command_id.to_owned(),
            account: account.wire_id.clone(),
            position_id: position_id.to_owned(),
        };
        // A retry must still resolve after its closing order filled, even if the position is now flat.
        if let Some(existing) =
            self.orders
                .existing_submission(command_id, &account.key, Some(position_id))
        {
            return self.forward_order(|| existing, message);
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
        self.forward_order(|| self.orders.submit(new), message)
    }

    fn keep(
        &self,
        account: &DirAccount,
        position_id: &str,
        body: &Value,
    ) -> Result<ExecReply, ApiError> {
        if !is_uuid(body_str(body, "command_id")?) {
            return Err(ApiError::invalid("command_id must be a UUID"));
        }
        let side = match body_str(body, "side")? {
            "long" => PositionSide::Long,
            "short" => PositionSide::Short,
            _ => return Err(ApiError::invalid("side must be \"long\" or \"short\"")),
        };
        if position_id.starts_with(VIRTUAL_PREFIX) {
            return self.virtual_command(account, position_id, body, Some(side));
        }
        match self
            .positions
            .position_of_account(&account.key, position_id)
        {
            Some(_) => Err(ApiError::invalid(
                "keep applies to a virtual position, not to a real one",
            )),
            None => Err(ApiError::not_found(format!(
                "unknown position {position_id}"
            ))),
        }
    }

    /// `close` of a virtual position (`keep` is `None`) or `keep` of one of its sides.
    fn virtual_command(
        &self,
        account: &DirAccount,
        virtual_id: &str,
        body: &Value,
        keep: Option<PositionSide>,
    ) -> Result<ExecReply, ApiError> {
        let command_id = body_str(body, "command_id")?;
        if !is_uuid(command_id) {
            return Err(ApiError::invalid("command_id must be a UUID"));
        }
        let message = match keep {
            None => GatewayMessage::ClosePosition {
                expires_at: None,
                command_id: command_id.to_owned(),
                account: account.wire_id.clone(),
                position_id: virtual_id.to_owned(),
            },
            Some(side) => GatewayMessage::KeepSide {
                expires_at: None,
                command_id: command_id.to_owned(),
                account: account.wire_id.clone(),
                virtual_id: virtual_id.to_owned(),
                side,
            },
        };
        let target = VirtualTarget {
            virtual_id: virtual_id.to_owned(),
            keep,
        };
        // A retry resolves whatever became of the virtual position since.
        if let Some(existing) =
            self.orders
                .existing_virtual_submission(command_id, &account.key, &target)
        {
            return self.forward_order(|| existing, message);
        }
        let record = self
            .positions
            .is_netting(&account.key)
            .then(|| self.positions.virtual_of_account(&account.key, virtual_id))
            .flatten()
            .ok_or_else(|| ApiError::not_found(format!("unknown position {virtual_id}")))?;
        if record.state == VirtualRecordState::Closed {
            return Err(ApiError::conflict("the position is closed"));
        }
        // What the Gateway can say before the plan: nothing it would have to compute.
        let (closing, quantity) = match keep {
            // Two sides, whether the record is `mixed` or became `unknown` while it was.
            None if record.sides.is_some() => (PositionSide::Flat, String::new()),
            None => (record.side, record.quantity),
            Some(PositionSide::Long) => (
                PositionSide::Short,
                record.sides.map(|s| s.short.quantity).unwrap_or_default(),
            ),
            Some(_) => (
                PositionSide::Long,
                record.sides.map(|s| s.long.quantity).unwrap_or_default(),
            ),
        };
        let kind = account
            .instruments
            .iter()
            .find(|i| i.symbol == record.symbol)
            .map(|i| i.kind.clone())
            .unwrap_or_default();
        let new = NewOrder {
            command_id: command_id.to_owned(),
            account: account.key.clone(),
            symbol: record.symbol,
            kind,
            side: match closing {
                PositionSide::Long => "sell",
                PositionSide::Short => "buy",
                PositionSide::Flat => "",
            }
            .to_owned(),
            order_type: "market".to_owned(),
            quantity,
            price: None,
            trigger_price: None,
            stop_in_market: None,
            custody: Custody::Venue,
            closes_position: target.closes_position(),
        };
        self.forward_order(|| self.orders.submit_virtual(new, target), message)
    }

    /// A submit and a position close share forwarding, the reply and the order deadline.
    fn forward_order(
        &self,
        record: impl FnOnce() -> Submitted,
        message: GatewayMessage,
    ) -> Result<ExecReply, ApiError> {
        let _gate = self.engine.send_gate();
        // Encode before recording anything: a command that cannot be written must not become `forwarded`.
        // Under the gate: a wait for it must not eat the limit.
        let line = encode_expiring(message, self.deadline)?;
        match record() {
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
            Submitted::LinkDown => Err(link_down()),
            Submitted::New(order) => {
                // One write, never repeated: a failed or lost socket write ends as `unknown`.
                // `send_gate` serializes recording and queueing against link transitions, which
                // install the sender before opening the books and close the books before detaching
                // the sender, so `send_line` cannot return `false` here. The same holds below.
                let sent = self.engine.send_line(line);
                debug_assert!(sent, "order recorded while engine link had no sender");
                let orders = Arc::clone(&self.orders);
                let id = order.command_id.clone();
                schedule_deadline(self.deadline, move || {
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
                expires_at: None,
                command_id: command_id.to_owned(),
                account: account.wire_id.clone(),
                order_command_id: order.command_id.clone(),
                quantity: quantity.map(str::to_owned),
                price: price.map(str::to_owned),
                trigger_price: trigger_price.map(str::to_owned),
                stop_in_market,
            },
        };
        let _gate = self.engine.send_gate();
        let line = encode_expiring(message, self.deadline)?;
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
            Dispatched::LinkDown => Err(link_down()),
            Dispatched::New(order, command) => {
                let sent = self.engine.send_line(line);
                debug_assert!(sent, "command recorded while engine link had no sender");
                let orders = Arc::clone(&self.orders);
                let id = command_id.to_owned();
                schedule_deadline(self.deadline, move || {
                    orders.command_deadline_expired(&id);
                });
                Ok(ExecReply {
                    status: StatusCode::ACCEPTED,
                    body: json!({"order": order, "command": command}),
                })
            }
        }
    }

    fn cancel_external_order(
        &self,
        account: &DirAccount,
        order_id: &str,
        body: &Value,
    ) -> Result<ExecReply, ApiError> {
        let command_id = body_str(body, "command_id")?;
        if !is_uuid(command_id) {
            return Err(ApiError::invalid("command_id must be a UUID"));
        }
        let line = encode_gateway(&GatewayMessage::CancelExternalOrder {
            command_id: command_id.to_owned(),
            account: account.wire_id.clone(),
            order_id: order_id.to_owned(),
        })
        .map_err(|e| ApiError::invalid(format!("the command is too large for the engine: {e}")))?;
        let _gate = self.engine.send_gate();
        match self
            .external_orders
            .cancel(&self.orders, &account.key, order_id, command_id)
        {
            CancelDispatched::Duplicate(record) => Ok(ExecReply {
                status: StatusCode::OK,
                body: json!({"external_order": record}),
            }),
            CancelDispatched::Conflict => Err(ApiError::conflict(
                "command_id is already in use for another command",
            )),
            CancelDispatched::NotFound => Err(ApiError::not_found(format!(
                "unknown external order {order_id}"
            ))),
            CancelDispatched::Refused(why) => Err(ApiError::conflict(why)),
            CancelDispatched::LinkDown => Err(link_down()),
            CancelDispatched::New(record) => {
                let sent = self.engine.send_line(line);
                debug_assert!(
                    sent,
                    "external cancel recorded while engine link had no sender"
                );
                let external_orders = Arc::clone(&self.external_orders);
                let id = command_id.to_owned();
                schedule_deadline(self.deadline, move || {
                    external_orders.deadline_expired(&id);
                });
                Ok(ExecReply {
                    status: StatusCode::ACCEPTED,
                    body: json!({"external_order": record}),
                })
            }
        }
    }
}

/// The instant of the host clock past which the engine does not start a command sent now with `limit`.
pub(crate) fn expires_in(limit: Duration) -> u64 {
    host_clock_ns().saturating_add(u64::try_from(limit.as_nanos()).unwrap_or(u64::MAX))
}

/// The line of an order command sent now: it expires `limit` from now, when the Gateway shows it as
/// `unknown`. Cancels never expire.
fn encode_expiring(mut message: GatewayMessage, limit: Duration) -> Result<String, ApiError> {
    if let GatewayMessage::SubmitOrder { expires_at, .. }
    | GatewayMessage::ModifyOrder { expires_at, .. }
    | GatewayMessage::ClosePosition { expires_at, .. }
    | GatewayMessage::KeepSide { expires_at, .. } = &mut message
    {
        *expires_at = Some(expires_in(limit));
    }
    encode_gateway(&message)
        .map_err(|e| ApiError::invalid(format!("the command is too large for the engine: {e}")))
}

fn link_down() -> ApiError {
    ApiError::engine_unavailable("the engine link is down; the command was not forwarded")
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
                | Below::ExternalOrders
                | Below::ExternalOrder(_)
                | Below::Positions
                | Below::RawPositions
                | Below::Balance
                | Below::Link
                | Below::Settings
                | Below::Quotes(..),
            ) => Ok(Requirement::Right(Right::Read)),
            (Op::Watch, _) => Err(ApiError::not_found(
                "only orders, external_orders, positions, balance, link, settings and quotes can be watched",
            )),
            // The op decides the right: grant and revoke are owner-only, submit needs `execute`. A wrong op for
            // the path is rejected by `exec`, after authorization.
            (Op::Exec, Below::Settings) => Ok(Requirement::Owner),
            (Op::Exec, _) => match body.and_then(|b| b.get("op")).and_then(Value::as_str) {
                Some("grant" | "revoke") => Ok(Requirement::Owner),
                Some("submit" | "cancel" | "modify" | "close" | "keep" | "panic_close") => {
                    Ok(Requirement::Right(Right::Execute))
                }
                _ => Err(ApiError::invalid(
                    "op must be \"grant\", \"revoke\", \"submit\", \"cancel\", \"modify\", \"close\", \"keep\" or \"panic_close\"",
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
        // The read bodies that show the account's picture say how old it can be.
        let with_link = |mut body: Value| {
            if let Some(link) = self.directory.link(&account.wire_id) {
                body["link"] = link;
            }
            body
        };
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
                Ok(with_link(out))
            }
            Below::Settings => self
                .directory
                .settings(&account.wire_id)
                .ok_or_else(|| ApiError::not_found("no settings reported yet")),
            Below::Balance => self
                .directory
                .balance(&account.key)
                .ok_or_else(|| ApiError::not_found("no balance reported yet")),
            Below::Link => {
                let mut body = self
                    .directory
                    .link(&account.wire_id)
                    .ok_or_else(|| ApiError::not_found("no link reported yet"))?;
                body["path"] = json!(account.key);
                Ok(body)
            }
            Below::Orders => Ok(with_link(
                json!({"orders": self.orders.orders_of(&account.key)}),
            )),
            Below::ExternalOrders => Ok(json!({
                "external_orders": self.external_orders.list_of(&account.key)
            })),
            Below::ExternalOrder(order_id) => {
                match self.external_orders.get(&account.key, &order_id) {
                    Some(record) => Ok(json!({"external_order": record})),
                    None => Err(ApiError::not_found(format!(
                        "unknown external order {order_id}"
                    ))),
                }
            }
            Below::Positions => Ok(with_link(
                json!({"positions": self.positions.list_of(&account.key)}),
            )),
            Below::RawPositions => Ok(with_link(
                json!({"positions": self.positions.positions_of(&account.key)}),
            )),
            Below::Position(_) => Err(ApiError::not_found("not readable")),
            Below::Order(order_id) => {
                if let Some(order) = self.orders.order_of_account(&account.key, &order_id) {
                    return Ok(json!({"order": order}));
                }
                if !tickbrew_proto::is_order_command_id(&order_id)
                    || self
                        .orders
                        .is_non_order_command_of_account(&account.key, &order_id)
                {
                    return Err(ApiError::not_found(format!("unknown order {order_id}")));
                }
                match self
                    .engine
                    .query_order(
                        account.wire_id.clone(),
                        account.key.clone(),
                        order_id.clone(),
                        account.is_simulated(),
                    )
                    .await
                {
                    Ok(ReadQueryOutcome::AlreadyInBook) => {
                        match self.orders.order_of_account(&account.key, &order_id) {
                            Some(order) => Ok(json!({"order": order})),
                            None => Err(ApiError::not_found(format!("unknown order {order_id}"))),
                        }
                    }
                    Ok(ReadQueryOutcome::CommandStatus {
                        command_id,
                        state,
                        code,
                        message,
                        started_at,
                    }) => {
                        if let Some(order) = self.orders.order_of_account(&account.key, &order_id) {
                            return Ok(json!({"order": order}));
                        }
                        match state {
                            tickbrew_proto::CommandState::Refused => {
                                let mut cmd = serde_json::Map::new();
                                cmd.insert("command_id".into(), json!(command_id));
                                cmd.insert("state".into(), json!("refused"));
                                if let Some(code) = code {
                                    cmd.insert("code".into(), json!(code));
                                }
                                if let Some(message) = message {
                                    cmd.insert("message".into(), json!(message));
                                }
                                Ok(json!({"command": cmd}))
                            }
                            tickbrew_proto::CommandState::InProgress => Ok(json!({
                                "command": {
                                    "command_id": command_id,
                                    "state": "in_progress",
                                }
                            })),
                            tickbrew_proto::CommandState::NotReceived => {
                                Err(ApiError::not_received(
                                    format!("command {order_id} was not received by the engine"),
                                    started_at,
                                ))
                            }
                            tickbrew_proto::CommandState::Done => {
                                Err(ApiError::not_found(format!("unknown order {order_id}")))
                            }
                        }
                    }
                    Ok(ReadQueryOutcome::NotAnOrder | ReadQueryOutcome::WrongAccount) => {
                        Err(ApiError::not_found(format!("unknown order {order_id}")))
                    }
                    Err(ReadQueryError::LinkUnavailable) => Err(link_down()),
                    Err(ReadQueryError::TooManyQueries) => Err(ApiError::engine_unavailable(
                        "too many order queries in flight",
                    )),
                    Err(ReadQueryError::Timeout) => {
                        Err(ApiError::engine_unavailable("no answer from the engine"))
                    }
                }
            }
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
            Below::RawPositions => {
                let (positions, rx) = self.positions.snapshot_and_subscribe_raw(&account.key);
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
            Below::ExternalOrders => {
                let (external_orders, rx) =
                    self.external_orders.snapshot_and_subscribe(&account.key);
                Ok(WatchSource {
                    initial: vec![json!({"type": "snapshot", "external_orders": external_orders})],
                    rx,
                    conflate_ms: None,
                })
            }
            Below::ExternalOrder(order_id) => {
                let (external_order, rx) = self
                    .external_orders
                    .single_snapshot_and_subscribe(&account.key, &order_id)
                    .ok_or_else(|| {
                        ApiError::not_found(format!("unknown external order {order_id}"))
                    })?;
                Ok(WatchSource {
                    initial: vec![json!({"type": "snapshot", "external_order": external_order})],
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
            Below::Link => {
                let (last, rx) = self
                    .directory
                    .link_and_subscribe(&account.key, &account.wire_id);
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
                // No real position id starts with `virtual-`.
                if position_id.starts_with(VIRTUAL_PREFIX) {
                    self.virtual_command(&account, &position_id, &body, None)
                } else {
                    self.close_position(&account, &position_id, &body)
                }
            }
            (Some("keep"), Below::Position(position_id)) => {
                self.keep(&account, &position_id, &body)
            }
            (Some(op @ ("cancel" | "modify")), Below::Order(order_id)) => {
                let op = if op == "cancel" {
                    CommandOp::Cancel
                } else {
                    CommandOp::Modify
                };
                self.command(&caller.user, &account, &order_id, op, &body)
            }
            (Some("cancel"), Below::ExternalOrder(order_id)) => {
                self.cancel_external_order(&account, &order_id, &body)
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
        let link = EngineLink::detached();
        let _lines = link.attach_for_test();
        orders.set_link_up();
        let external_orders = Arc::new(ExternalOrderBook::new(hub.clone()));
        let positions = Arc::new(PositionBook::new(hub.clone()));
        let adapter = Adapter::new(
            vec!["alice".into()],
            HashMap::new(),
            access,
            directory,
            orders.clone(),
            external_orders,
            positions.clone(),
            Arc::new(Market::new(hub)),
            link,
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
                owner: tickbrew_proto::Owner::Tickbrew,
                side: if closed {
                    PositionSide::Flat
                } else {
                    PositionSide::Long
                },
                quantity: if closed { "0" } else { "2" }.into(),
                avg_px_open: "100.25".into(),
                venue_avg_px_open: None,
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

#[cfg(test)]
mod netting_tests {
    use super::*;
    use crate::{
        link::{EngineLinkState, LinkHandle, LinkTiming, spawn_owner},
        module::Hub,
    };
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
        net::{
            TcpListener, TcpStream, UnixListener,
            unix::{OwnedReadHalf, OwnedWriteHalf},
        },
    };

    const ACCOUNT: &str = "adapter:/sim/TickBrew/sim/SIM-001";
    const BASE: &str = "/sim/TickBrew/sim/SIM-001";
    const VID: &str = "virtual-SYN";

    struct Fixture {
        adapter: Arc<Adapter>,
        access: Arc<AccessControl>,
        directory: Arc<Directory>,
        orders: Arc<OrderBook>,
        external_orders: Arc<ExternalOrderBook>,
        link: EngineLink,
        _link_handle: LinkHandle,
        listener: UnixListener,
        _dir: tempfile::TempDir,
        to_gateway: OwnedWriteHalf,
        from_gateway: Lines<BufReader<OwnedReadHalf>>,
        seq: u64,
    }

    fn fixture_engine_config() -> tickbrew_proto::config::EngineConfig {
        tickbrew_proto::config::EngineConfig {
            accounts: vec![tickbrew_proto::config::AccountConfig {
                id: "SIM-001".into(),
                oms: Oms::Hedging,
                currency: "USD".into(),
                starting_balance: "1000".into(),
            }],
            instruments: vec![tickbrew_proto::config::InstrumentConfig {
                symbol: "SYN".into(),
                tick_size: "0.01".into(),
                size_increment: "1".into(),
                quote_currency: "USD".into(),
                start_price: "100.00".into(),
                top_size: "10".into(),
                description: None,
                asset_class: None,
                category: None,
            }],
            ctrader: vec![],
            cache_database: None,
            clx_deadline_ms: None,
        }
    }

    fn fixture_hello() -> Value {
        json!({"v":1,"type":"hello","engine":"test","version":"0","nautilus":"0.69",
            "run_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c0000",
            "accounts":[{"account":"SIM-001","adapter":"sim","broker":"TickBrew",
                "environment":"sim","number":"SIM-001","oms":"hedging","currency":"USD"}],
            "instruments":[{"symbol":"SYN","kind":"cfd","tick_size":"0.01","price_precision":2,
                "size_increment":"1","size_precision":0,"quote_currency":"USD","lot_size":null,
                "description":null,"attributes":{},"accounts":["SIM-001"]}]})
    }

    async fn accept_hello(
        listener: &UnixListener,
        send_replay_done: bool,
    ) -> (Lines<BufReader<OwnedReadHalf>>, OwnedWriteHalf) {
        let (stream, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("gateway connected")
            .unwrap();
        let (r, mut w) = stream.into_split();
        let hello = fixture_hello();
        w.write_all(format!("{hello}\n").as_bytes()).await.unwrap();
        if send_replay_done {
            w.write_all(b"{\"v\":1,\"type\":\"replay_done\"}\n")
                .await
                .unwrap();
        }
        (BufReader::new(r).lines(), w)
    }

    impl Fixture {
        async fn new() -> Self {
            let hub = Hub::default();
            let access = Arc::new(AccessControl::new(HashMap::new()));
            let directory = Arc::new(Directory::new(
                hub.clone(),
                access.clone(),
                HashMap::from([("SIM-001".into(), "alice".into())]),
            ));
            let orders = Arc::new(OrderBook::new(hub.clone()));
            let external_orders = Arc::new(ExternalOrderBook::new(hub.clone()));
            let positions = Arc::new(PositionBook::new(hub.clone()));
            let market = Arc::new(Market::new(hub));
            let link = EngineLink::detached();
            let dir = tempfile::tempdir().unwrap();
            let socket = dir.path().join("engine.sock");
            let listener = UnixListener::bind(&socket).unwrap();
            let timing = LinkTiming {
                connect_timeout: Duration::from_secs(5),
                hello_timeout: Duration::from_secs(60),
                retry_interval: Duration::from_millis(10),
                ping_interval: Duration::from_secs(3600),
                idle_timeout: Duration::from_secs(3600),
            };
            let (link_handle, ready) = spawn_owner(
                socket,
                fixture_engine_config(),
                timing,
                Duration::from_secs(60),
                orders.clone(),
                external_orders.clone(),
                positions.clone(),
                market.clone(),
                directory.clone(),
                link.clone(),
            );
            let ((from_gateway, to_gateway), ready) =
                tokio::join!(accept_hello(&listener, true), ready);
            ready.unwrap().unwrap();
            let adapter = Arc::new(Adapter::new(
                vec!["alice".into()],
                HashMap::new(),
                access.clone(),
                directory.clone(),
                orders.clone(),
                external_orders.clone(),
                positions.clone(),
                market.clone(),
                link.clone(),
                Duration::from_secs(60),
                Duration::from_secs(5),
            ));
            Self {
                adapter,
                access,
                directory,
                orders,
                external_orders,
                link,
                _link_handle: link_handle,
                listener,
                _dir: dir,
                to_gateway,
                from_gateway,
                seq: 0,
            }
        }

        /// Writes engine lines and waits until the Gateway has applied them all.
        async fn engine(&mut self, lines: &[Value]) {
            self.seq += 1;
            let mut text = String::new();
            for line in lines {
                text.push_str(&format!("{line}\n"));
            }
            let marker = json!({"v":1,"type":"account_balance","account":"SIM-001",
                "currency":"USD","balance":"1","ts_event":self.seq});
            text.push_str(&format!("{marker}\n"));
            self.to_gateway.write_all(text.as_bytes()).await.unwrap();
            let seq = self.seq;
            tokio::time::timeout(Duration::from_secs(2), async {
                while self
                    .directory
                    .balance(ACCOUNT)
                    .is_none_or(|b| b["ts_event"] != seq)
                {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .expect("engine lines applied");
        }

        /// Ends the intent `command_id` with an engine refusal, so that another may follow.
        async fn engine_refuses(&mut self, command_id: &str) {
            let line = json!({"v":1,"type":"error","command_id":command_id,
                "code":"invalid_state","message":"no"});
            self.to_gateway
                .write_all(format!("{line}\n").as_bytes())
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        async fn lose_link(&mut self) {
            self.to_gateway.shutdown().await.unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while self.link.state() != EngineLinkState::Lost {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .expect("link lost");
        }

        async fn reconnect_replaying(&mut self) {
            let (from, to) = accept_hello(&self.listener, false).await;
            self.from_gateway = from;
            self.to_gateway = to;
            tokio::time::timeout(Duration::from_secs(2), async {
                while self.link.state() != EngineLinkState::Replaying {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .expect("replaying");
        }

        async fn finish_replay(&mut self) {
            self.to_gateway
                .write_all(b"{\"v\":1,\"type\":\"replay_done\"}\n")
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while self.link.state() != EngineLinkState::Live {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .expect("live");
        }

        async fn reconnect(&mut self) {
            self.reconnect_replaying().await;
            self.finish_replay().await;
        }

        async fn sent(&mut self) -> Value {
            let line = tokio::time::timeout(Duration::from_secs(2), self.from_gateway.next_line())
                .await
                .expect("a command")
                .unwrap()
                .unwrap();
            serde_json::from_str(&line).unwrap()
        }

        async fn nothing_sent(&mut self) {
            assert!(
                tokio::time::timeout(Duration::from_millis(100), self.from_gateway.next_line())
                    .await
                    .is_err(),
                "nothing must reach the engine"
            );
        }

        async fn read(&self, tail: &str) -> Value {
            let caller = Caller {
                user: "alice".into(),
            };
            self.adapter
                .read(&caller, &format!("{BASE}/{tail}"), "")
                .await
                .unwrap()
        }

        async fn watch(&self, tail: &str) -> WatchSource {
            let caller = Caller {
                user: "alice".into(),
            };
            self.adapter
                .watch(&caller, &format!("{BASE}/{tail}"))
                .await
                .unwrap()
        }

        async fn exec(&self, tail: &str, body: Value) -> Result<(u16, Value), (u16, String)> {
            let caller = Caller {
                user: "alice".into(),
            };
            match self
                .adapter
                .exec(&caller, &format!("{BASE}/{tail}"), body)
                .await
            {
                Ok(reply) => Ok((reply.status.as_u16(), reply.body)),
                Err(error) => Err((error.status.as_u16(), error.code.to_owned())),
            }
        }

        async fn order(&self, id: &str) -> Value {
            self.read(&format!("orders/{id}")).await["order"].clone()
        }
    }

    /// The sent line without its `expires_at`, which it must carry.
    fn unexpiring(mut line: Value) -> Value {
        assert!(
            line.as_object_mut().unwrap().remove("expires_at").is_some(),
            "no expires_at: {line}"
        );
        line
    }

    fn id(n: u32) -> String {
        format!("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c{n:04}")
    }

    fn position(event: &str, pid: &str, quantity: &str, ts: u64, vid: Option<&str>) -> Value {
        let mut line = json!({"v":1,"type":"position_event","event":event,"account":"SIM-001",
            "symbol":"SYN","position_id":pid,"owner":"tickbrew","side":if event == "closed" {"flat"} else {"long"},
            "quantity":quantity,"avg_px_open":"99.75","avg_px_close":null,"realized_pnl":"0.00",
            "currency":"USD","ts_opened":ts,"ts_closed":null,"ts_event":ts,"ts_init":ts});
        if let Some(vid) = vid {
            line["virtual_id"] = json!(vid);
        }
        line
    }

    fn virtual_position(state: &str, quantity: &str, ids: &[&str], ts: u64) -> Value {
        json!({"v":1,"type":"virtual_position","account":"SIM-001","symbol":"SYN","virtual_id":VID,
            "state":state,"side":if state == "closed" {"flat"} else {"long"},"quantity":quantity,
            "avg_px_open":"99.75","realized_pnl":"0.00","unrealized_pnl":"0.45","currency":"USD",
            "position_ids":ids,"unknown":false,"ts_opened":ts,"ts_closed":null,"ts_event":ts})
    }

    fn mixed() -> Value {
        let mut line = virtual_position("mixed", "1", &["P1", "P2"], 10);
        line["avg_px_open"] = Value::Null;
        line["sides"] = json!({
            "long":{"quantity":"3","avg_px_open":"99.75","unrealized_pnl":"0.45","position_ids":["P1"]},
            "short":{"quantity":"2","avg_px_open":"99.00","unrealized_pnl":"-0.10","position_ids":["P2"]}});
        line
    }

    fn settings(mode: &str) -> Value {
        json!({"v":1,"type":"account_settings","account":"SIM-001","command_id":null,"persisted":true,
            "settings":{"position_mode":mode,"netting_entries":"add_to_first","reduction_order":"fifo",
                "reversal":"off","warnings_popup":"on","warnings_confirm":"on",
                "virtual_stops":"emulated","authority":"full"}})
    }

    fn received(command_id: &str) -> Value {
        json!({"v":1,"type":"command_received","command_id":command_id,"client_order_id":"",
            "duplicate":false})
    }

    fn leg(id: &str, kind: &str, position: Option<&str>, quantity: &str) -> Value {
        json!({"client_order_id":id,"kind":kind,"side":"sell","position_id":position,
            "quantity":quantity,"after_closes":false})
    }

    fn plan(
        command_id: &str,
        side: Option<&str>,
        quantity: &str,
        legs: &[Value],
        last: bool,
    ) -> Value {
        json!({"v":1,"type":"netting_plan","command_id":command_id,"account":"SIM-001",
            "symbol":"SYN","virtual_id":VID,"origin":"submit","side":side,"quantity":quantity,
            "legs":legs,"cut":null,"last":last,"ts_event":100})
    }

    fn leg_event(command_id: &str, leg: &str, status: &str, filled: &str, ts: u64) -> Value {
        json!({"v":1,"type":"order_event","event":status,"status":status,"command_id":command_id,
            "account":"SIM-001","symbol":"SYN","client_order_id":leg,"filled_qty":filled,
            "leaves_qty":"0","avg_px":"100","custody":"venue","ts_event":ts,"ts_init":ts})
    }

    fn netting_status(command_id: &str, leg: &str, status: &str, stopped: Option<&str>) -> Value {
        let mut line = json!({"v":1,"type":"netting_status","command_id":command_id,
            "account":"SIM-001","legs":[{"client_order_id":leg,"status":status}],"ts_event":150});
        if let Some(stopped) = stopped {
            line["stopped"] = json!(stopped);
        }
        line
    }

    fn submit(command_id: &str, quantity: &str) -> Value {
        json!({"op":"submit","command_id":command_id,"instrument":"cfd/SYN","side":"sell",
            "order_type":"market","quantity":quantity})
    }

    fn ids(list: &Value) -> Vec<(String, Option<bool>)> {
        list["positions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| {
                (
                    p["position_id"].as_str().unwrap().to_owned(),
                    p["virtual"].as_bool(),
                )
            })
            .collect()
    }

    fn listed(entries: &[(&str, bool)]) -> Vec<(String, Option<bool>)> {
        entries
            .iter()
            .map(|(id, v)| ((*id).to_owned(), Some(*v)))
            .collect()
    }

    fn phase_one(pid: &str, quantity: &str, ts: u64) -> Value {
        json!({"position_id":pid,"path":ACCOUNT,"symbol":"SYN","state":"open","side":"long",
            "quantity":quantity,"avg_px_open":"99.75","venue_avg_px_open":null,"owner":"tickbrew","avg_px_close":null,"realized_pnl":"0.00",
            "currency":"USD","ts_opened":ts,"ts_closed":null,"ts_event":ts})
    }

    #[tokio::test]
    async fn netting_lists_virtual_records_and_apart_positions_while_raw_stays_phase_one() {
        let mut f = Fixture::new().await;
        let mut watch = f.watch("positions").await;
        f.engine(&[
            position("opened", "P1", "2", 10, Some(VID)),
            position("opened", "P2", "1", 11, None),
            // Open before the switch: only the virtual record names it.
            position("opened", "P3", "1", 12, None),
            virtual_position("open", "3", &["P1", "P3"], 10),
        ])
        .await;
        let raw = json!({"positions":[phase_one("P1","2",10), phase_one("P2","1",11),
            phase_one("P3","1",12)]});
        assert_eq!(f.read("positions").await, raw);
        assert_eq!(f.read("raw_positions").await, raw);
        for pid in ["P1", "P2", "P3"] {
            assert_eq!(watch.rx.try_recv().unwrap()["position"]["position_id"], pid);
        }
        assert!(
            watch.rx.try_recv().is_err(),
            "a raw virtual line notifies nobody"
        );

        f.engine(&[settings("netting")]).await;
        let list = f.read("positions").await;
        assert_eq!(ids(&list), listed(&[(VID, true), ("P2", false)]));
        assert_eq!(
            list["positions"][0],
            json!({"virtual":true,"position_id":VID,"path":ACCOUNT,"symbol":"SYN","state":"open",
                "side":"long","quantity":"3","avg_px_open":"99.75","realized_pnl":"0.00",
                "unrealized_pnl":"0.45","currency":"USD","position_ids":["P1","P3"],"owners":{"P1":"tickbrew","P3":"tickbrew"},
                "unknown":false,"ts_opened":10,"ts_closed":null,"ts_event":10})
        );
        let snapshot = watch.rx.try_recv().unwrap();
        assert_eq!(snapshot["type"], "snapshot");
        assert_eq!(snapshot["positions"], list["positions"]);
        assert!(watch.rx.try_recv().is_err());
        assert_eq!(
            f.watch("positions").await.initial[0]["positions"],
            list["positions"]
        );
        assert_eq!(f.read("raw_positions").await, raw);

        let mut raw_watch = f.watch("raw_positions").await;
        assert_eq!(raw_watch.initial[0]["positions"], raw["positions"]);
        f.engine(&[
            position("changed", "P1", "4", 10, Some(VID)),
            virtual_position("open", "5", &["P1", "P3"], 10),
        ])
        .await;
        let update = raw_watch.rx.try_recv().unwrap();
        assert_eq!(update["position"], phase_one("P1", "4", 10));
        assert!(raw_watch.rx.try_recv().is_err());
        let update = watch.rx.try_recv().unwrap();
        assert_eq!(update["type"], "position_update");
        assert_eq!(update["position"]["position_id"], VID);
        assert_eq!(update["position"]["quantity"], "5");
        assert!(watch.rx.try_recv().is_err(), "a member is not listed");
    }

    #[tokio::test]
    async fn a_raw_settings_line_discards_open_virtual_records_and_forgets_membership() {
        let mut f = Fixture::new().await;
        let mut closed = virtual_position("closed", "0", &["P0"], 1);
        closed["ts_closed"] = json!(5);
        f.engine(&[
            settings("netting"),
            position("closed", "P0", "0", 1, Some(VID)),
            closed,
            position("opened", "P1", "2", 10, Some(VID)),
            virtual_position("open", "2", &["P1"], 10),
        ])
        .await;
        let mut watch = f.watch("positions").await;
        f.engine(&[settings("raw")]).await;
        let snapshot = watch.rx.try_recv().unwrap();
        assert_eq!(snapshot["type"], "snapshot");
        assert_eq!(
            snapshot["positions"],
            f.read("raw_positions").await["positions"]
        );
        assert_eq!(f.read("positions").await, f.read("raw_positions").await);
        // Back to netting without new virtual lines: the open cycle is gone, the closed one stays.
        f.engine(&[settings("netting")]).await;
        assert_eq!(
            ids(&f.read("positions").await),
            listed(&[(VID, true), ("P1", false)])
        );
        assert_eq!(f.read("positions").await["positions"][0]["state"], "closed");
    }

    #[tokio::test]
    async fn a_reconnect_replay_loses_and_duplicates_nothing() {
        let mut f = Fixture::new().await;
        let replay = [
            position("opened", "P1", "2", 10, Some(VID)),
            position("opened", "P2", "1", 11, None),
            virtual_position("open", "2", &["P1"], 10),
            settings("netting"),
        ];
        f.engine(&replay).await;
        let before = f.read("positions").await;
        f.lose_link().await;
        let lost = f.read("positions").await;
        assert_eq!(ids(&lost), ids(&before));
        assert_eq!(lost["positions"][0]["state"], "unknown");
        assert_eq!(lost["positions"][1]["state"], "unknown");
        f.reconnect().await;
        f.engine(&replay).await;
        assert_eq!(f.read("positions").await, before);

        // A position opened while the Gateway was away, listed only by the virtual record, is hidden again;
        // a cycle that started anew replaces the one the engine no longer has.
        f.lose_link().await;
        f.reconnect().await;
        let mut watch = f.watch("positions").await;
        f.engine(&[
            position("opened", "P4", "1", 20, None),
            virtual_position("open", "1", &["P4"], 20),
        ])
        .await;
        assert_eq!(
            ids(&f.read("positions").await),
            listed(&[("P2", false), (VID, true)])
        );
        assert_eq!(f.read("positions").await["positions"][1]["ts_opened"], 20);
        let mut last = Value::Null;
        while let Ok(message) = watch.rx.try_recv() {
            last = (*message).clone();
        }
        assert_eq!(last["type"], "snapshot");
        assert_eq!(last["positions"], f.read("positions").await["positions"]);
    }

    async fn http(
        address: std::net::SocketAddr,
        token: &str,
        method: &str,
        tail: &str,
        body: &str,
    ) -> u16 {
        let mut stream = TcpStream::connect(address).await.unwrap();
        let request = format!(
            "{method} /v1/ns/adapter{BASE}/{tail} HTTP/1.1\r\nhost: x\r\nauthorization: Bearer {token}\r\n\
             content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await.unwrap();
        reply.split(' ').nth(1).unwrap().parse().unwrap()
    }

    #[tokio::test]
    async fn rights_are_checked_before_raw_positions_close_or_keep() {
        let mut f = Fixture::new().await;
        f.engine(&[
            settings("netting"),
            virtual_position("open", "2", &["P1"], 10),
        ])
        .await;
        f.access
            .grant("/adapter/sim/TickBrew/sim/SIM-001", "carol", &[Right::Read]);
        let gateway = crate::Gateway {
            tokens: [("carol", "carol"), ("dave", "dave")]
                .map(|(t, u)| (t.to_owned(), u.to_owned()))
                .into(),
            access: f.access.clone(),
            modules: vec![f.adapter.clone()],
            _link_handle: None,
        };
        let router = crate::http::router(Arc::new(gateway), None);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(crate::serve(listener, router));
        assert_eq!(
            http(address, "carol", "GET", "raw_positions", "").await,
            200
        );
        assert_eq!(http(address, "dave", "GET", "raw_positions", "").await, 403);
        for body in [
            json!({"op":"close","command_id":id(1)}),
            json!({"op":"keep","command_id":id(2),"side":"long"}),
        ] {
            let status = http(
                address,
                "carol",
                "POST",
                &format!("positions/{VID}"),
                &body.to_string(),
            )
            .await;
            assert_eq!(status, 403, "{body}");
        }
        f.nothing_sent().await;
    }

    #[tokio::test]
    async fn close_and_keep_of_a_virtual_position_forward_and_refuse_by_status() {
        let mut f = Fixture::new().await;
        let close = |n| json!({"op":"close","command_id":id(n)});
        let keep = |n, side: &str| json!({"op":"keep","command_id":id(n),"side":side});
        let virtual_path = format!("positions/{VID}");
        f.engine(&[
            position("opened", "P9", "1", 9, None),
            virtual_position("open", "2", &["P1"], 10),
        ])
        .await;
        let not_found = Err((404, "not_found".to_owned()));
        let invalid = Err((400, "invalid".to_owned()));
        let conflict = Err((409, "conflict".to_owned()));
        // A raw account has no virtual position.
        assert_eq!(f.exec(&virtual_path, close(1)).await, not_found);
        assert_eq!(f.exec(&virtual_path, keep(1, "long")).await, not_found);
        f.engine(&[settings("netting")]).await;
        assert_eq!(f.exec("positions/virtual-NOPE", close(1)).await, not_found);
        assert_eq!(
            f.exec("positions/virtual-NOPE", keep(1, "long")).await,
            not_found
        );
        assert_eq!(f.exec("positions/P9", keep(1, "long")).await, invalid);
        assert_eq!(f.exec("positions/P404", keep(1, "long")).await, not_found);
        assert_eq!(f.exec(&virtual_path, keep(1, "flat")).await, invalid);
        assert_eq!(
            f.exec(&virtual_path, json!({"op":"close","command_id":"x"}))
                .await,
            invalid
        );
        f.nothing_sent().await;

        let (status, reply) = f.exec(&virtual_path, close(1)).await.unwrap();
        assert_eq!(status, 202);
        assert_eq!(reply["order"]["state"], "forwarded");
        assert_eq!(reply["order"]["side"], "sell");
        assert_eq!(reply["order"]["quantity"], "2");
        assert_eq!(reply["order"]["order_type"], "market");
        assert_eq!(reply["order"]["reduce_only"], true);
        assert_eq!(reply["order"]["closes_position"], VID);
        assert!(reply["order"].get("netting").is_none());
        assert_eq!(
            unexpiring(f.sent().await),
            json!({"v":1,"type":"close_position","command_id":id(1),"account":"SIM-001","position_id":VID})
        );
        assert_eq!(f.exec(&virtual_path, close(1)).await.unwrap().0, 200);
        assert_eq!(f.exec(&virtual_path, keep(1, "long")).await, conflict);
        assert_eq!(f.exec("positions/P9", close(1)).await, conflict);
        assert_eq!(f.exec(&virtual_path, close(2)).await, conflict);
        assert_eq!(f.exec(&virtual_path, keep(2, "long")).await, conflict);
        f.nothing_sent().await;

        f.engine(&[received(&id(1))]).await;
        assert_eq!(f.order(&id(1)).await["state"], "received");
        assert_eq!(f.order(&id(1)).await["client_order_id"], Value::Null);
        // An unknown outcome allows a manual retry.
        f.engine(&[
            plan(
                &id(1),
                Some("sell"),
                "2",
                &[leg("L1", "close", Some("P1"), "2")],
                true,
            ),
            netting_status(&id(1), "L1", "unknown", None),
        ])
        .await;
        assert_eq!(f.order(&id(1)).await["state"], "unknown");
        f.engine(&[mixed()]).await;
        let (status, reply) = f.exec(&virtual_path, keep(3, "long")).await.unwrap();
        assert_eq!(status, 202);
        assert_eq!(reply["order"]["side"], "buy");
        assert_eq!(reply["order"]["quantity"], "2");
        assert_eq!(reply["order"]["reduce_only"], true);
        assert_eq!(
            unexpiring(f.sent().await),
            json!({"v":1,"type":"keep_side","command_id":id(3),"account":"SIM-001",
                "virtual_id":VID,"side":"long"})
        );
        assert_eq!(f.exec(&virtual_path, keep(3, "long")).await.unwrap().0, 200);
        assert_eq!(f.exec(&virtual_path, keep(3, "short")).await, conflict);
        f.engine(&[
            json!({"v":1,"type":"error","command_id":id(3),"code":"invalid_state",
            "message":"not mixed"}),
        ])
        .await;
        assert_eq!(f.order(&id(3)).await["state"], "refused");
        assert_eq!(f.order(&id(3)).await["reason"], "invalid_state: not mixed");

        let mut closed = virtual_position("closed", "0", &["P1"], 10);
        closed["ts_closed"] = json!(11);
        f.engine(&[closed]).await;
        assert_eq!(f.exec(&virtual_path, close(4)).await, conflict);
        assert_eq!(f.exec(&virtual_path, close(1)).await.unwrap().0, 200);
        f.nothing_sent().await;
    }

    #[tokio::test]
    async fn an_intent_without_primary_follows_its_chunked_plan_and_a_cut_leg_never_counts() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        let command = id(1);
        assert_eq!(
            f.exec("orders", submit(&command, "3")).await.unwrap().0,
            202
        );
        f.sent().await;
        f.engine(&[received(&command)]).await;
        let order = f.order(&command).await;
        assert_eq!(order["state"], "received");
        assert_eq!(order["client_order_id"], Value::Null);
        assert!(order.get("netting").is_none());

        let legs = [
            leg("L1", "close", Some("P1"), "1"),
            leg("L2", "close", Some("P2"), "1"),
        ];
        let cut = leg("L3", "cut", None, "1");
        f.engine(&[plan(&command, Some("sell"), "3", &legs, false)])
            .await;
        assert_eq!(f.order(&command).await["state"], "received");
        let mut watch = f.watch(&format!("orders/{command}")).await;
        f.engine(&[plan(
            &command,
            Some("sell"),
            "3",
            std::slice::from_ref(&cut),
            true,
        )])
        .await;
        let order = f.order(&command).await;
        assert_eq!(order["state"], "working");
        assert_eq!(order["filled_quantity"], "0");
        let mut expected_plan = plan(
            &command,
            Some("sell"),
            "3",
            &[legs[0].clone(), legs[1].clone(), cut],
            true,
        );
        for key in ["v", "type", "last"] {
            expected_plan.as_object_mut().unwrap().remove(key);
        }
        assert_eq!(order["netting"]["plan"], expected_plan);
        assert_eq!(order["netting"]["status"], "working");
        assert_eq!(
            order["netting"]["legs"][0],
            json!({"client_order_id":"L1","kind":"close","side":"sell","position_id":"P1",
                "quantity":"1","status":null,"filled_quantity":null,"avg_px":null,"reason":null})
        );
        assert_eq!(watch.rx.try_recv().unwrap()["order"], order);

        let mut fill = leg_event(&command, "L1", "filled", "1", 200);
        fill["last_px"] = json!("100");
        fill["last_qty"] = json!("1");
        fill["trade_id"] = json!("T1");
        fill["position_id"] = json!("P1");
        let mut denied = leg_event(&command, "L3", "denied", "0", 201);
        denied["reason"] = json!("cut: reversal off");
        f.engine(&[fill, denied]).await;
        assert_eq!(f.order(&command).await["state"], "working");
        f.engine(&[leg_event(&command, "L2", "partially_filled", "0.5", 202)])
            .await;
        let order = f.order(&command).await;
        assert_eq!(order["filled_quantity"], "1.5");
        assert_eq!(order["fills"][0]["position_id"], "P1");
        f.engine(&[leg_event(&command, "L2", "filled", "1", 203)])
            .await;
        let order = f.order(&command).await;
        assert_eq!(order["state"], "filled");
        assert_eq!(order["netting"]["status"], "filled");
        assert_eq!(order["filled_quantity"], "2");
        assert_eq!(order["side"], "sell");
        assert_eq!(order["quantity"], "3");
        assert_eq!(order["netting"]["legs"][2]["status"], "denied");
        assert_eq!(order["netting"]["legs"][2]["reason"], "cut: reversal off");
        assert_eq!(order["reason"], Value::Null);
        // A repeated submit resolves to the same record and is not forwarded.
        assert_eq!(
            f.exec("orders", submit(&command, "3")).await.unwrap().0,
            200
        );
        f.nothing_sent().await;
    }

    #[tokio::test]
    async fn stopped_unknown_and_late_intents() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        for n in [1, 2] {
            f.exec("orders", submit(&id(n), "3")).await.unwrap();
            f.sent().await;
        }
        let mut entry = leg("E1", "entry", None, "1");
        entry["after_closes"] = json!(true);
        let mut rejected = leg_event(&id(1), "L1", "rejected", "0", 200);
        rejected["reason"] = json!("no");
        f.engine(&[
            received(&id(1)),
            plan(
                &id(1),
                Some("sell"),
                "3",
                &[leg("L1", "close", Some("P1"), "2"), entry],
                true,
            ),
            rejected,
            netting_status(&id(1), "E1", "not_sent", Some("close L1 rejected")),
        ])
        .await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["state"], "incomplete");
        assert_eq!(order["netting"]["status"], "incomplete");
        assert_eq!(order["netting"]["plan"]["stopped"], "close L1 rejected");
        assert_eq!(order["netting"]["legs"][0]["reason"], "no");
        assert_eq!(order["netting"]["legs"][1]["status"], "not_sent");

        let legs = [
            leg("M1", "close", Some("P2"), "2"),
            leg("M2", "close", Some("P3"), "1"),
        ];
        f.engine(&[
            received(&id(2)),
            plan(&id(2), Some("sell"), "3", &legs, true),
            netting_status(&id(2), "M1", "unknown", None),
        ])
        .await;
        assert_eq!(f.order(&id(2)).await["state"], "working");
        f.engine(&[leg_event(&id(2), "M2", "canceled", "0", 201)])
            .await;
        // Unknown wins over incomplete.
        let order = f.order(&id(2)).await;
        assert_eq!(order["state"], "unknown");
        assert_eq!(order["netting"]["status"], "unknown");
        assert_eq!(order["unknown_reason"], "deadline_expired");
        assert_eq!(order["late"], false);
        f.engine(&[leg_event(&id(2), "M1", "filled", "2", 202)])
            .await;
        let order = f.order(&id(2)).await;
        assert_eq!(order["state"], "incomplete");
        assert_eq!(order["late"], true);
        assert_eq!(order["filled_quantity"], "2");
    }

    #[tokio::test]
    async fn a_mixed_close_has_no_side_and_the_virtual_record_carries_sides() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting"), mixed()]).await;
        let record = f.read("positions").await["positions"][0].clone();
        assert_eq!(record["state"], "mixed");
        assert_eq!(record["sides"], mixed()["sides"]);
        let (_, reply) = f
            .exec(
                &format!("positions/{VID}"),
                json!({"op":"close","command_id":id(1)}),
            )
            .await
            .unwrap();
        assert_eq!(reply["order"]["side"], Value::Null);
        let mut long = leg("L1", "close", Some("P1"), "3");
        let mut short = leg("L2", "close", Some("P2"), "2");
        long["side"] = json!("sell");
        short["side"] = json!("buy");
        f.engine(&[
            received(&id(1)),
            plan(&id(1), None, "5", &[long, short], true),
        ])
        .await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["side"], Value::Null);
        assert_eq!(order["quantity"], "5");
        assert_eq!(order["netting"]["plan"]["side"], Value::Null);
    }

    #[tokio::test]
    async fn a_lost_link_marks_legs_and_unfinished_intents_unknown() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        for n in [1, 2] {
            f.exec("orders", submit(&id(n), "2")).await.unwrap();
            f.sent().await;
        }
        f.engine(&[
            received(&id(1)),
            plan(
                &id(1),
                Some("sell"),
                "2",
                &[leg("D1", "close", Some("P1"), "2")],
                true,
            ),
            leg_event(&id(1), "D1", "filled", "2", 200),
            received(&id(2)),
            plan(
                &id(2),
                Some("sell"),
                "2",
                &[
                    leg("W1", "close", Some("P2"), "1"),
                    leg("W2", "close", Some("P3"), "1"),
                ],
                true,
            ),
            leg_event(&id(2), "W1", "filled", "1", 201),
        ])
        .await;
        let finished = f.order(&id(1)).await;
        f.lose_link().await;
        assert_eq!(f.order(&id(1)).await, finished);
        let order = f.order(&id(2)).await;
        assert_eq!(order["state"], "unknown");
        assert_eq!(order["unknown_reason"], "engine_link_lost");
        assert_eq!(order["netting"]["status"], "unknown");
        assert_eq!(order["netting"]["legs"][0]["status"], "filled");
        assert_eq!(order["netting"]["legs"][1]["status"], "unknown");
    }

    #[tokio::test]
    async fn a_held_order_follows_its_events_until_the_plan_and_a_restored_leg_updates_only_its_leg()
     {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        let command = id(1);
        let body = json!({"op":"submit","command_id":command,"instrument":"cfd/SYN","side":"sell",
            "order_type":"limit","quantity":"2","price":"101.00","custody":"local"});
        f.exec("orders", body).await.unwrap();
        f.sent().await;
        let mut emulated = leg_event(&command, "H1", "emulated", "0", 200);
        emulated["custody"] = json!("local");
        f.engine(&[emulated]).await;
        let order = f.order(&command).await;
        assert_eq!(order["state"], "emulated");
        assert_eq!(order["client_order_id"], "H1");
        assert!(order.get("netting").is_none());

        f.engine(&[
            leg_event(&command, "H1", "released", "0", 201),
            plan(
                &command,
                Some("sell"),
                "2",
                &[leg("H1", "close", Some("P1"), "2")],
                true,
            ),
            leg_event(&command, "H1", "accepted", "0", 202),
        ])
        .await;
        let order = f.order(&command).await;
        assert_eq!(order["state"], "working");
        assert_eq!(order["custody"], "venue");
        assert_eq!(order["order_type"], "limit");
        assert_eq!(order["netting"]["legs"][0]["status"], "accepted");

        f.engine(&[
            json!({"v":1,"type":"order_snapshot","command_id":command,"account":"SIM-001",
            "symbol":"SYN","client_order_id":"H1","venue_order_id":"V1","side":"buy",
            "order_type":"market","quantity":"9","price":null,"trigger_price":null,
            "status":"filled","filled_qty":"2","avg_px":"101","custody":"venue",
            "stop_in_market":null,"reduce_only":true,"closes_position":"P1","ts_event":203,
            "ts_init":203}),
        ])
        .await;
        let order = f.order(&command).await;
        assert_eq!(order["state"], "filled");
        assert_eq!(order["side"], "sell");
        assert_eq!(order["quantity"], "2");
        assert_eq!(order["filled_quantity"], "2");
        assert_eq!(order["netting"]["legs"][0]["avg_px"], "101");
    }

    #[tokio::test]
    async fn two_panic_closes_that_share_a_child_id_are_told_apart_by_their_target() {
        let mut f = Fixture::new().await;
        f.engine(&[position("opened", "P2", "1", 11, None)]).await;
        let adapter = f.adapter.clone();
        let command = id(1);
        let request = tokio::spawn(async move {
            let caller = Caller {
                user: "alice".into(),
            };
            adapter
                .exec(
                    &caller,
                    BASE,
                    json!({"op":"panic_close","command_id":command}),
                )
                .await
                .map(|reply| reply.body)
        });
        f.sent().await;
        let child = id(2);
        let action = |target: &str| {
            json!({"account":"SIM-001","target":"position","target_id":target,"symbol":"SYN",
                "child_command_id":child})
        };
        f.engine(&[
            json!({"v":1,"type":"clx_plan","command_id":id(1),"actions":[action("P1"), action("P2")]}),
            json!({"v":1,"type":"clx_summary","command_id":id(1),"last":true,"results":[
                {"action":action("P1"),"outcome":"closed"},
                {"action":action("P2"),"outcome":"unknown"}]}),
        ])
        .await;
        assert_eq!(request.await.unwrap().ok().unwrap()["complete"], true);
        let mut event = leg_event(&child, "C-2", "submitted", "0", 300);
        event["closes_position"] = json!("P2");
        f.engine(&[event]).await;
        assert_eq!(f.order(&child).await["closes_position"], "P2");
        assert_eq!(f.order(&child).await["side"], "sell");
    }

    #[tokio::test]
    async fn a_set_refused_with_invalid_state_is_a_conflict() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        let adapter = f.adapter.clone();
        let command = id(1);
        let body = json!({"op":"set","command_id":command,"settings":{"position_mode":"raw"}});
        let request = tokio::spawn(async move {
            let caller = Caller {
                user: "alice".into(),
            };
            adapter
                .exec(&caller, &format!("{BASE}/settings"), body)
                .await
                .map(|reply| reply.status.as_u16())
                .map_err(|e| (e.status.as_u16(), e.code.to_owned()))
        });
        f.sent().await;
        f.engine(&[
            json!({"v":1,"type":"error","command_id":command,"code":"invalid_state",
            "message":"position_mode: an intent is in progress"}),
        ])
        .await;
        assert_eq!(request.await.unwrap(), Err((409, "conflict".to_owned())));
    }

    fn snapshot(command_id: &str, leg: &str, position: &str, status: &str) -> Value {
        let filled = if status == "filled" { "1" } else { "0" };
        json!({"v":1,"type":"order_snapshot","command_id":command_id,"account":"SIM-001",
            "symbol":"SYN","client_order_id":leg,"venue_order_id":"V1","side":"sell",
            "order_type":"market","quantity":"1","price":null,"trigger_price":null,
            "status":status,"filled_qty":filled,"avg_px":null,"custody":"venue",
            "stop_in_market":null,"reduce_only":true,"closes_position":position,"ts_event":200,
            "ts_init":200})
    }

    fn close(command_id: &str) -> Value {
        json!({"op":"close","command_id":command_id})
    }

    fn leg_states(order: &Value) -> Vec<(String, Value, Value)> {
        order["netting"]["legs"]
            .as_array()
            .expect("legs")
            .iter()
            .map(|l| {
                (
                    l["client_order_id"].as_str().unwrap().to_owned(),
                    l["position_id"].clone(),
                    l["status"].clone(),
                )
            })
            .collect()
    }

    fn state_of(id: &str, position: &str, status: &str) -> (String, Value, Value) {
        (id.to_owned(), json!(position), json!(status))
    }

    #[tokio::test]
    async fn several_child_orders_without_a_plan_keep_every_leg_and_reservation() {
        let mut f = Fixture::new().await;
        f.engine(&[
            position("opened", "P1", "1", 10, None),
            position("opened", "P2", "1", 11, None),
            snapshot(&id(1), "O-1", "P1", "accepted"),
        ])
        .await;
        let single = f.order(&id(1)).await;
        assert!(single.get("netting").is_none());
        assert_eq!(single["state"], "accepted");

        f.engine(&[snapshot(&id(1), "O-2", "P2", "accepted")]).await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["netting"]["plan"], Value::Null);
        assert_eq!(order["state"], "working");
        assert_eq!(order["netting"]["status"], "working");
        assert_eq!(order["quantity"], "2");
        assert_eq!(order["netting"]["legs"][0]["kind"], "close");

        f.engine(&[leg_event(&id(1), "O-1", "filled", "1", 201)])
            .await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["state"], "working");
        assert_eq!(
            leg_states(&order),
            [
                state_of("O-1", "P1", "filled"),
                state_of("O-2", "P2", "accepted")
            ]
        );
        assert_eq!(
            f.exec("positions/P2", close(&id(2))).await,
            Err((409, "conflict".to_owned()))
        );
        f.nothing_sent().await;
        assert_eq!(f.exec("positions/P1", close(&id(3))).await.unwrap().0, 202);
        f.sent().await;

        f.engine(&[leg_event(&id(1), "O-2", "filled", "1", 202)])
            .await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["state"], "filled");
        assert_eq!(order["filled_quantity"], "2");
    }

    #[tokio::test]
    async fn a_child_order_after_a_finished_one_reopens_the_record() {
        let mut f = Fixture::new().await;
        f.engine(&[
            snapshot(&id(1), "O-1", "P1", "filled"),
            snapshot(&id(1), "O-2", "P2", "accepted"),
        ])
        .await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["state"], "working");
        assert_eq!(
            leg_states(&order),
            [
                state_of("O-1", "P1", "filled"),
                state_of("O-2", "P2", "accepted")
            ]
        );
    }

    async fn adopted_closes_case(count: usize, known: bool) {
        let mut f = Fixture::new().await;
        let child = id(2);
        let targets: Vec<_> = (1..=count).map(|n| format!("P{n}")).collect();
        let positions: Vec<_> = targets
            .iter()
            .enumerate()
            .map(|(n, p)| position("opened", p, "1", 10 + n as u64, None))
            .collect();
        f.engine(&positions).await;
        if known {
            f.engine(&[snapshot(&child, "C-1", "P1", "accepted")]).await;
        }
        let adapter = f.adapter.clone();
        let request = tokio::spawn(async move {
            adapter
                .exec(
                    &Caller {
                        user: "alice".into(),
                    },
                    BASE,
                    json!({"op":"panic_close","command_id":id(1)}),
                )
                .await
                .map(|reply| reply.body)
        });
        f.sent().await;
        let actions: Vec<_> = targets.iter().map(|p|json!({"account":"SIM-001","target":"position","target_id":p,"symbol":"SYN","child_command_id":child})).collect();
        let results: Vec<_> = actions
            .iter()
            .map(|a| json!({"action":a,"outcome":"unknown"}))
            .collect();
        f.engine(&[
            json!({"v":1,"type":"clx_plan","command_id":id(1),"actions":actions}),
            json!({"v":1,"type":"clx_summary","command_id":id(1),"last":true,"results":results}),
        ])
        .await;
        request.await.unwrap().unwrap();
        let events: Vec<_> = targets
            .iter()
            .enumerate()
            .map(|(n, p)| {
                let mut event = leg_event(
                    &child,
                    &format!("C-{}", n + 1),
                    "accepted",
                    "0",
                    300 + n as u64,
                );
                event["closes_position"] = json!(p);
                event
            })
            .collect();
        f.engine(&events).await;
        let order = f.order(&child).await;
        assert_eq!(order["netting"]["legs"].as_array().unwrap().len(), count);
        for (n, p) in targets.iter().enumerate() {
            assert_eq!(order["netting"]["legs"][n]["kind"], "close");
            assert_eq!(order["netting"]["legs"][n]["position_id"], *p);
            assert_eq!(
                f.exec(&format!("positions/{p}"), close(&id(n as u32 + 3)))
                    .await,
                Err((409, "conflict".to_owned()))
            );
        }
        let mut fill = leg_event(&child, "C-1", "filled", "1", 400);
        fill["closes_position"] = json!("P1");
        fill["position_id"] = json!("P1");
        f.engine(&[fill]).await;
        let order = f.order(&child).await;
        assert_eq!(order["state"], "working");
        assert_eq!(order["netting"]["legs"][0]["status"], "filled");
        for n in 1..count {
            assert_eq!(order["netting"]["legs"][n]["status"], "accepted");
        }
    }
    #[tokio::test]
    async fn adopted_closes_of_an_unknown_command_keep_one_leg_each() {
        adopted_closes_case(2, false).await;
    }
    #[tokio::test]
    async fn three_adopted_closes_accept_before_any_fill() {
        adopted_closes_case(3, false).await;
    }
    #[tokio::test]
    async fn adopted_closes_keep_a_child_known_from_snapshot() {
        adopted_closes_case(3, true).await;
    }

    #[tokio::test]
    async fn close_events_keep_unannounced_and_closed_positions_reserved() {
        let mut f = Fixture::new().await;
        f.engine(&[
            position("opened", "P-closed", "1", 10, None),
            position("closed", "P-closed", "0", 20, None),
        ])
        .await;
        for (n, target) in ["P-unannounced", "P-closed"].iter().enumerate() {
            let command = id(n as u32 + 10);
            let mut event = leg_event(&command, &format!("C-{n}"), "accepted", "0", 300);
            event["closes_position"] = json!(target);
            f.engine(&[event]).await;
            let order = f.order(&command).await;
            assert_eq!(order["closes_position"], *target);
            assert_eq!(order["state"], "accepted");
            // A later position announcement must see the reservation established by acceptance.
            f.engine(&[position("opened", target, "1", 400, None)])
                .await;
            assert_eq!(
                f.exec(&format!("positions/{target}"), close(&id(n as u32 + 20)))
                    .await,
                Err((409, "conflict".to_owned()))
            );
        }
    }

    #[tokio::test]
    async fn a_snapshot_of_a_planned_record_is_checked_and_updates_the_primary() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        f.exec("orders", submit(&id(1), "1")).await.unwrap();
        f.sent().await;
        let mut held = leg_event(&id(1), "H1", "emulated", "0", 90);
        held["custody"] = json!("local");
        f.engine(&[
            held,
            plan(
                &id(1),
                Some("sell"),
                "1",
                &[leg("H1", "close", Some("P1"), "1")],
                true,
            ),
        ])
        .await;
        let before = f.order(&id(1)).await;
        let mut foreign = snapshot(&id(1), "H1", "P1", "filled");
        foreign["account"] = json!("SIM-999");
        f.engine(&[foreign]).await;
        assert_eq!(f.order(&id(1)).await, before);

        f.engine(&[snapshot(&id(1), "H1", "P1", "accepted")]).await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["custody"], "venue");
        assert_eq!(order["venue_order_id"], "V1");
        assert_eq!(order["netting"]["legs"][0]["status"], "accepted");
    }

    #[tokio::test]
    async fn a_repeated_plan_changes_nothing() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        f.exec("orders", submit(&id(1), "1")).await.unwrap();
        f.sent().await;
        let legs = [leg("L1", "close", Some("P1"), "1")];
        let line = plan(&id(1), Some("sell"), "1", &legs, true);
        f.engine(&[
            received(&id(1)),
            line.clone(),
            leg_event(&id(1), "L1", "accepted", "0", 200),
        ])
        .await;
        let working = f.order(&id(1)).await;
        f.engine(std::slice::from_ref(&line)).await;
        assert_eq!(f.order(&id(1)).await, working);
        f.engine(&[leg_event(&id(1), "L1", "filled", "1", 201)])
            .await;
        let filled = f.order(&id(1)).await;
        f.engine(&[plan(&id(1), Some("sell"), "1", &legs, false), line.clone()])
            .await;
        assert_eq!(f.order(&id(1)).await, filled);
    }

    #[tokio::test]
    async fn lines_before_the_last_plan_line_are_applied_when_the_plan_completes() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        f.exec("orders", submit(&id(1), "3")).await.unwrap();
        f.sent().await;
        let first = [leg("L1", "close", Some("P1"), "1")];
        let rest = [
            leg("L2", "close", Some("P2"), "1"),
            leg("L3", "entry", None, "1"),
        ];
        f.engine(&[
            received(&id(1)),
            netting_status(&id(1), "L3", "not_sent", Some("close L2 unknown")),
            plan(&id(1), Some("sell"), "3", &first, false),
            leg_event(&id(1), "L1", "filled", "1", 200),
            netting_status(&id(1), "L2", "unknown", None),
        ])
        .await;
        assert_eq!(f.order(&id(1)).await["state"], "received");
        f.engine(&[plan(&id(1), Some("sell"), "3", &rest, true)])
            .await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["state"], "unknown");
        assert_eq!(order["netting"]["legs"][0]["status"], "filled");
        assert_eq!(order["netting"]["legs"][1]["status"], "unknown");
        assert_eq!(order["netting"]["legs"][2]["status"], "not_sent");
        assert_eq!(order["netting"]["plan"]["stopped"], "close L2 unknown");
        assert_eq!(order["filled_quantity"], "1");
    }

    #[tokio::test]
    async fn lines_waiting_for_a_plan_are_applied_when_the_link_is_lost() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        f.exec("orders", submit(&id(1), "2")).await.unwrap();
        f.sent().await;
        f.engine(&[
            received(&id(1)),
            plan(
                &id(1),
                Some("sell"),
                "2",
                &[leg("L1", "close", Some("P1"), "2")],
                false,
            ),
            leg_event(&id(1), "L1", "filled", "2", 200),
        ])
        .await;
        f.lose_link().await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["state"], "filled");
        assert_eq!(order["filled_quantity"], "2");
    }

    #[tokio::test]
    async fn a_newer_closed_cycle_removes_the_stale_unclosed_one() {
        let mut f = Fixture::new().await;
        f.engine(&[
            settings("netting"),
            virtual_position("open", "1", &["P1"], 10),
        ])
        .await;
        f.lose_link().await;
        f.reconnect().await;
        let mut watch = f.watch("positions").await;
        f.engine(&[virtual_position("closed", "0", &["P2"], 20)])
            .await;
        let list = f.read("positions").await;
        assert_eq!(list["positions"].as_array().unwrap().len(), 1);
        assert_eq!(list["positions"][0]["ts_opened"], 20);
        assert_eq!(watch.rx.try_recv().unwrap()["positions"], list["positions"]);
    }

    #[tokio::test]
    async fn members_named_only_by_a_replaced_cycle_stay_hidden() {
        let mut f = Fixture::new().await;
        f.engine(&[
            position("opened", "P1", "1", 10, None),
            settings("netting"),
            virtual_position("open", "1", &["P1"], 10),
        ])
        .await;
        f.engine(&[virtual_position("open", "1", &["P4"], 20)])
            .await;
        assert_eq!(ids(&f.read("positions").await), listed(&[(VID, true)]));
        f.engine(&[settings("raw"), settings("netting")]).await;
        assert_eq!(ids(&f.read("positions").await), listed(&[("P1", false)]));
    }

    #[tokio::test]
    async fn netting_survives_an_account_rename() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        let renamed = json!({"v":1,"type":"account_update","account":{"account":"SIM-001",
            "adapter":"sim","broker":"TickBrew","environment":"sim","number":"NEW","oms":"hedging",
            "currency":"USD"},"instruments":[{"symbol":"SYN","kind":"cfd","tick_size":"0.01",
            "price_precision":2,"size_increment":"1","size_precision":0,"quote_currency":"USD",
            "lot_size":null,"description":null,"attributes":{},"accounts":["SIM-001"]}]});
        let marker = json!({"v":1,"type":"account_balance","account":"SIM-001","currency":"USD",
            "balance":"1","ts_event":999});
        let text = format!(
            "{renamed}\n{}\n{}\n{marker}\n",
            position("opened", "P1", "1", 10, Some(VID)),
            virtual_position("open", "1", &["P1"], 10),
        );
        f.to_gateway.write_all(text.as_bytes()).await.unwrap();
        let account = "adapter:/sim/TickBrew/sim/NEW";
        tokio::time::timeout(Duration::from_secs(2), async {
            while f
                .directory
                .balance(account)
                .is_none_or(|b| b["ts_event"] != 999)
            {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("engine lines applied");
        let caller = Caller {
            user: "alice".into(),
        };
        let base = "/sim/TickBrew/sim/NEW";
        let list = f
            .adapter
            .read(&caller, &format!("{base}/positions"), "")
            .await
            .unwrap();
        assert_eq!(ids(&list), listed(&[(VID, true)]));
        for (n, body) in [
            (1, close(&id(1))),
            (2, json!({"op":"keep","command_id":id(2),"side":"long"})),
        ] {
            let reply = f
                .adapter
                .exec(&caller, &format!("{base}/positions/{VID}"), body)
                .await
                .map(|r| r.status.as_u16())
                .map_err(|e| e.message);
            assert_eq!(reply, Ok(202), "command {n}");
            f.sent().await;
            f.engine_refuses(&id(n)).await;
        }
    }

    #[tokio::test]
    async fn a_leg_lost_with_the_link_keeps_its_reason() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        f.exec("orders", submit(&id(1), "2")).await.unwrap();
        f.sent().await;
        f.engine(&[
            received(&id(1)),
            plan(
                &id(1),
                Some("sell"),
                "2",
                &[
                    leg("L1", "close", Some("P1"), "1"),
                    leg("L2", "close", Some("P2"), "1"),
                ],
                true,
            ),
        ])
        .await;
        f.lose_link().await;
        f.reconnect_replaying().await;
        f.to_gateway
            .write_all(b"{\"v\":1,\"type\":\"replay_done\"}\n")
            .await
            .unwrap();
        let query = f.sent().await;
        assert_eq!(query["type"], "query_command");
        assert_eq!(query["command_id"], id(1));
        f.to_gateway
            .write_all(
                format!(
                    "{}\n",
                    json!({"v":1,"type":"command_status","command_id":id(1),"account":"SIM-001","state":"in_progress"})
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while f.link.state() != EngineLinkState::Live {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("live");
        f.engine(&[leg_event(&id(1), "L1", "accepted", "0", 200)])
            .await;
        assert_eq!(f.order(&id(1)).await["state"], "working");
        f.engine(&[leg_event(&id(1), "L1", "filled", "1", 201)])
            .await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["state"], "unknown");
        assert_eq!(order["unknown_reason"], "engine_link_lost");
    }

    #[tokio::test]
    async fn closing_an_unknown_two_sided_record_names_no_side() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting"), mixed()]).await;
        f.lose_link().await;
        f.reconnect().await;
        let (status, reply) = f
            .exec(&format!("positions/{VID}"), close(&id(1)))
            .await
            .unwrap();
        assert_eq!(status, 202);
        assert_eq!(reply["order"]["side"], Value::Null);
        assert_eq!(reply["order"]["quantity"], "");
    }

    #[tokio::test]
    async fn an_event_of_an_ended_leg_still_answers_its_command() {
        let mut f = Fixture::new().await;
        f.engine(&[settings("netting")]).await;
        let body = json!({"op":"submit","command_id":id(1),"instrument":"cfd/SYN","side":"sell",
            "order_type":"limit","quantity":"2","price":"101.00","custody":"local"});
        f.exec("orders", body).await.unwrap();
        f.sent().await;
        f.engine(&[leg_event(&id(1), "H1", "emulated", "0", 200)])
            .await;
        f.exec(
            &format!("orders/{}", id(1)),
            json!({"op":"cancel","command_id":id(2)}),
        )
        .await
        .unwrap();
        f.sent().await;
        f.engine(&[
            plan(
                &id(1),
                Some("sell"),
                "2",
                &[
                    leg("L1", "close", Some("P1"), "2"),
                    leg("H1", "cut", None, "1"),
                ],
                true,
            ),
            leg_event(&id(1), "H1", "denied", "0", 201),
        ])
        .await;
        let mut refusal = leg_event(&id(1), "H1", "denied", "0", 202);
        refusal["event"] = json!("cancel_rejected");
        refusal["cause_command_id"] = json!(id(2));
        refusal["reason"] = json!("already denied");
        let mut watch = f.watch(&format!("orders/{}", id(1))).await;
        f.engine(&[refusal]).await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["commands"][0]["state"], "rejected");
        assert_eq!(order["commands"][0]["reason"], "already denied");
        assert_eq!(watch.rx.try_recv().unwrap()["order"], order);
    }

    fn ext_order(order_id: &str, state: &str, ts_event: u64, cancel: Value) -> Value {
        json!({
            "v": 1,
            "type": "external_order",
            "account": "SIM-001",
            "symbol": "SYN",
            "order_id": order_id,
            "venue_order_id": format!("V-{order_id}"),
            "owner": "external",
            "side": "buy",
            "order_type": "limit",
            "quantity": "10",
            "filled_qty": "0",
            "price": "99.50",
            "trigger_price": null,
            "state": state,
            "reduce_only": false,
            "cancel": cancel,
            "ts_event": ts_event,
        })
    }

    async fn ws_upgrade_raw(address: std::net::SocketAddr, token: Option<&str>, tail: &str) -> u16 {
        let mut stream = TcpStream::connect(address).await.unwrap();
        let protocols = match token {
            Some(t) => format!("tickbrew.v1, bearer.{t}"),
            None => "tickbrew.v1".to_owned(),
        };
        let request = format!(
            "GET /v1/ns/adapter{BASE}/{tail} HTTP/1.1\r\nhost: x\r\n\
             connection: Upgrade\r\nupgrade: websocket\r\nsec-websocket-version: 13\r\n\
             sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             sec-websocket-protocol: {protocols}\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut status_line = String::new();
        reader.read_line(&mut status_line).await.unwrap();
        status_line.split(' ').nth(1).unwrap().parse().unwrap()
    }

    async fn http_raw(
        address: std::net::SocketAddr,
        token: Option<&str>,
        method: &str,
        tail: &str,
        body: &str,
    ) -> u16 {
        let mut stream = TcpStream::connect(address).await.unwrap();
        let auth = token
            .map(|t| format!("authorization: Bearer {t}\r\n"))
            .unwrap_or_default();
        let request = format!(
            "{method} /v1/ns/adapter{BASE}/{tail} HTTP/1.1\r\nhost: x\r\n{auth}\
             content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await.unwrap();
        reply.split(' ').nth(1).unwrap().parse().unwrap()
    }

    #[tokio::test]
    async fn external_orders_list_order_watch_and_terminal_removal() {
        let mut f = Fixture::new().await;
        // First appearance timestamps arrive out of order: E2 (ts 100) must sort before E1 (ts 200).
        f.engine(&[
            ext_order("E1", "working", 200, Value::Null),
            ext_order("E2", "working", 100, Value::Null),
        ])
        .await;
        // Updating E2 with a higher ts_event keeps its first-appearance order.
        let mut e2_partial = ext_order("E2", "working", 300, Value::Null);
        e2_partial["filled_qty"] = json!("3");
        f.engine(&[e2_partial]).await;

        let list = f.read("external_orders").await;
        let items = list["external_orders"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["order_id"], "E2");
        assert_eq!(items[0]["path"], ACCOUNT);
        assert_eq!(items[0]["filled_qty"], "3");
        assert_eq!(items[0]["ts_event"], 300);
        assert_eq!(items[0].get("account"), None);
        assert_eq!(items[1]["order_id"], "E1");
        assert_eq!(items[1]["path"], ACCOUNT);

        // `<account>/orders` does not list external orders.
        assert_eq!(f.read("orders").await["orders"], json!([]));

        // Watch snapshot and single terminal emission before leaving the list.
        let mut list_watch = f.watch("external_orders").await;
        assert_eq!(list_watch.initial[0]["type"], "snapshot");
        assert_eq!(
            list_watch.initial[0]["external_orders"],
            list["external_orders"]
        );

        let mut single_watch = f.watch("external_orders/E2").await;
        assert_eq!(single_watch.initial[0]["type"], "snapshot");
        assert_eq!(single_watch.initial[0]["external_order"]["order_id"], "E2");

        let ended = ext_order("E2", "filled", 400, Value::Null);
        f.engine(&[ended.clone(), ended]).await;
        let update = list_watch.rx.try_recv().unwrap();
        assert_eq!(update["type"], "external_order_update");
        assert_eq!(update["external_order"]["order_id"], "E2");
        assert_eq!(update["external_order"]["state"], "filled");
        assert!(
            list_watch.rx.try_recv().is_err(),
            "ended order must be sent once"
        );
        let single_update = single_watch.rx.try_recv().unwrap();
        assert_eq!(single_update["type"], "external_order_update");
        assert_eq!(single_update["external_order"]["state"], "filled");
        assert!(single_watch.rx.try_recv().is_err());

        // E2 left the working list, while its final state stays readable at its own path.
        let after = f.read("external_orders").await;
        assert_eq!(after["external_orders"].as_array().unwrap().len(), 1);
        assert_eq!(after["external_orders"][0]["order_id"], "E1");
        assert_eq!(
            f.read("external_orders/E2").await["external_order"]["state"],
            "filled"
        );
    }

    #[tokio::test]
    async fn external_orders_link_loss_and_reconnect_replay_settle_list() {
        let mut f = Fixture::new().await;
        f.engine(&[
            ext_order("E1", "working", 100, Value::Null),
            ext_order("E2", "working", 200, Value::Null),
        ])
        .await;
        let mut list_watch = f.watch("external_orders").await;
        f.lose_link().await;
        let lost = f.read("external_orders").await;
        assert_eq!(lost["external_orders"].as_array().unwrap().len(), 2);
        assert_eq!(lost["external_orders"][0]["state"], "unknown");
        assert_eq!(lost["external_orders"][1]["state"], "unknown");
        let mut lost_events = Vec::new();
        while let Ok(msg) = list_watch.rx.try_recv() {
            lost_events.push((*msg).clone());
        }
        assert_eq!(lost_events.len(), 2);
        assert!(
            lost_events
                .iter()
                .all(|m| m["type"] == "external_order_update"
                    && m["external_order"]["state"] == "unknown")
        );

        // Reconnect replays only E1; E2 is no longer reported and leaves the list at replay_done.
        f.reconnect_replaying().await;
        f.engine(&[ext_order("E1", "working", 100, Value::Null)])
            .await;
        f.finish_replay().await;
        let settled = f.read("external_orders").await;
        assert_eq!(settled["external_orders"].as_array().unwrap().len(), 1);
        assert_eq!(settled["external_orders"][0]["order_id"], "E1");
        assert_eq!(settled["external_orders"][0]["state"], "working");
        let mut last = Value::Null;
        while let Ok(msg) = list_watch.rx.try_recv() {
            last = (*msg).clone();
        }
        assert_eq!(last["type"], "snapshot");
        assert_eq!(last["external_orders"], settled["external_orders"]);

        // Reconnect with zero external orders drops E1 once replay_done arrives.
        f.lose_link().await;
        assert_eq!(
            f.read("external_orders").await["external_orders"][0]["state"],
            "unknown"
        );
        f.reconnect_replaying().await;
        f.engine(&[json!({"v": 1, "type": "pong", "nonce": 1})])
            .await;
        assert_eq!(
            f.read("external_orders").await["external_orders"][0]["state"],
            "unknown",
            "pong must not finish replay before replay_done"
        );
        f.finish_replay().await;
        assert_eq!(
            f.read("external_orders").await["external_orders"],
            json!([])
        );
    }

    #[tokio::test]
    async fn external_order_cancel_errors_idempotency_shared_registry_and_deadline() {
        let mut f = Fixture::new().await;
        let not_found = Err((404, "not_found".to_owned()));
        let conflict = Err((409, "conflict".to_owned()));
        let invalid = Err((400, "invalid".to_owned()));

        // Unknown order -> 404.
        assert_eq!(
            f.exec(
                "external_orders/NOPE",
                json!({"op":"cancel","command_id":id(1)})
            )
            .await,
            not_found
        );
        f.nothing_sent().await;

        f.engine(&[
            ext_order("E1", "working", 100, Value::Null),
            ext_order("E2", "working", 200, Value::Null),
        ])
        .await;

        // Wrong op -> 400.
        assert_eq!(
            f.exec(
                "external_orders/E1",
                json!({"op":"modify","command_id":id(1)})
            )
            .await,
            invalid
        );
        f.nothing_sent().await;

        // Valid cancel -> 202, cancel.state = pending, forwards cancel_external_order.
        let (status, body) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(1)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        assert_eq!(body["external_order"]["order_id"], "E1");
        assert_eq!(body["external_order"]["cancel"]["command_id"], id(1));
        assert_eq!(body["external_order"]["cancel"]["state"], "pending");
        assert_eq!(
            f.sent().await,
            json!({"v":1,"type":"cancel_external_order","command_id":id(1),"account":"SIM-001","order_id":"E1"})
        );

        // Same command_id (case-insensitive) and same operation -> 200 current state, nothing sent.
        let (status, dup) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(1).to_uppercase()}),
            )
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(dup, body);
        f.nothing_sent().await;

        // Same command_id on another external order -> 409 conflict.
        assert_eq!(
            f.exec(
                "external_orders/E2",
                json!({"op":"cancel","command_id":id(1)})
            )
            .await,
            conflict
        );
        // Same command_id reused as an order submit -> 409 conflict (shared registry).
        assert_eq!(
            f.exec(
                "orders",
                json!({"op":"submit","command_id":id(1),"instrument":"cfd/SYN","side":"buy","order_type":"limit","quantity":"1","price":"99.00"})
            )
            .await,
            conflict
        );
        // Second cancel with a new command_id while pending -> 409 conflict.
        assert_eq!(
            f.exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(2)})
            )
            .await,
            conflict
        );
        f.nothing_sent().await;

        // Engine error -> cancel.state = refused with code and message in reason.
        f.engine(&[json!({
            "v": 1,
            "type": "error",
            "command_id": id(1),
            "code": "not_owned",
            "message": "order E1 is not owned by TickBrew"
        })])
        .await;
        let refused = f.read("external_orders/E1").await;
        assert_eq!(refused["external_order"]["cancel"]["state"], "refused");
        assert_eq!(
            refused["external_order"]["cancel"]["reason"],
            "not_owned: order E1 is not owned by TickBrew"
        );

        // After refusal, a new cancel is allowed; expire its deadline and verify unknown + manual retry.
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(3)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        // Engine ack + pending projection do NOT clear the deadline.
        f.engine(&[
            json!({"v":1,"type":"command_received","command_id":id(3),"client_order_id":"E1","duplicate":false}),
            ext_order("E1", "working", 250, json!({"command_id":id(3),"state":"pending","reason":null})),
        ])
        .await;
        f.external_orders.deadline_expired(&id(3));
        assert_eq!(
            f.read("external_orders/E1").await["external_order"]["cancel"]["state"],
            "unknown"
        );
        f.nothing_sent().await;
        // Manual retry with a fresh command_id is allowed after unknown; engine refuses with
        // invalid_state because id(3) has no answer yet, so cancel goes back to id(3) (unknown)
        // with the engine's text until the venue answers id(3).
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(4)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.engine(&[json!({
            "v": 1,
            "type": "error",
            "command_id": id(4),
            "code": "invalid_state",
            "message": "order E1 is closed or a cancel is already in flight"
        })])
        .await;
        let rolled_back = f.read("external_orders/E1").await;
        assert_eq!(rolled_back["external_order"]["cancel"]["command_id"], id(3));
        assert_eq!(rolled_back["external_order"]["cancel"]["state"], "unknown");
        assert_eq!(
            rolled_back["external_order"]["cancel"]["reason"],
            "invalid_state: order E1 is closed or a cancel is already in flight"
        );
        // Venue answers id(3) later -> order ends canceled; new cancel gets 409, duplicate id(4) gets 200.
        f.engine(&[ext_order(
            "E1",
            "canceled",
            300,
            json!({"command_id":id(3),"state":"pending","reason":null}),
        )])
        .await;
        assert_eq!(
            f.exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(5)})
            )
            .await,
            conflict
        );
        let (status, replay) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(4)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(replay["external_order"]["state"], "canceled");

        // Command id already used for an order submit cannot be reused for external cancel.
        let (status, _) = f
            .exec(
                "orders",
                json!({"op":"submit","command_id":id(6),"instrument":"cfd/SYN","side":"buy","order_type":"limit","quantity":"1","price":"99.00"}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        assert_eq!(
            f.exec(
                "external_orders/E2",
                json!({"op":"cancel","command_id":id(6)})
            )
            .await,
            conflict
        );
        // External cancel id also conflicts with settings set and CLX in the shared registry.
        assert!(
            !f.orders
                .reserve_settings(&id(1), "sim/TickBrew/sim/SIM-001")
        );
        assert!(
            !f.orders
                .reserve_clx(&id(1), vec!["sim/TickBrew/sim/SIM-001".into()])
        );
        assert!(
            f.orders
                .reserve_settings(&id(7), "sim/TickBrew/sim/SIM-001")
        );
        assert_eq!(
            f.exec(
                "external_orders/E2",
                json!({"op":"cancel","command_id":id(7)})
            )
            .await,
            conflict
        );
        assert!(
            f.orders
                .reserve_clx(&id(8), vec!["sim/TickBrew/sim/SIM-001".into()])
        );
        assert_eq!(
            f.exec(
                "external_orders/E2",
                json!({"op":"cancel","command_id":id(8)})
            )
            .await,
            conflict
        );
        // Unknown single external order read and watch return 404.
        let caller = Caller {
            user: "alice".into(),
        };
        assert_eq!(
            f.adapter
                .read(&caller, &format!("{BASE}/external_orders/NOPE"), "")
                .await
                .unwrap_err()
                .status,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            f.adapter
                .watch(&caller, &format!("{BASE}/external_orders/NOPE"))
                .await
                .err()
                .expect("404 on unknown watch")
                .status,
            StatusCode::NOT_FOUND
        );
        // Exec on collection path returns 400.
        assert_eq!(
            f.exec("external_orders", json!({"op":"cancel","command_id":id(9)}))
                .await,
            invalid
        );
        f.nothing_sent().await;

        // While link is down, new cancel is 503 and does not reserve the command id.
        f.lose_link().await;
        assert_eq!(
            f.exec(
                "external_orders/E2",
                json!({"op":"cancel","command_id":id(10)})
            )
            .await,
            Err((503, "engine_unavailable".to_owned()))
        );
        f.reconnect_replaying().await;
        f.engine(&[ext_order("E2", "working", 200, Value::Null)])
            .await;
        f.to_gateway
            .write_all(b"{\"v\":1,\"type\":\"replay_done\"}\n")
            .await
            .unwrap();
        let query = f.sent().await;
        assert_eq!(query["type"], "query_command");
        assert_eq!(query["command_id"], id(6));
        f.to_gateway
            .write_all(
                format!(
                    "{}\n",
                    json!({"v":1,"type":"command_status","command_id":id(6),"account":"SIM-001","state":"not_received"})
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while f.link.state() != EngineLinkState::Live {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("live");
        let (status, _) = f
            .exec(
                "external_orders/E2",
                json!({"op":"cancel","command_id":id(10)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
    }

    #[tokio::test]
    async fn external_orders_authorization_blocks_before_dispatch() {
        let mut f = Fixture::new().await;
        f.engine(&[ext_order("E1", "working", 100, Value::Null)])
            .await;
        f.access
            .grant("/adapter/sim/TickBrew/sim/SIM-001", "carol", &[Right::Read]);
        let gateway = crate::Gateway {
            tokens: [("alice", "alice"), ("carol", "carol"), ("dave", "dave")]
                .map(|(t, u)| (t.to_owned(), u.to_owned()))
                .into(),
            access: f.access.clone(),
            modules: vec![f.adapter.clone()],
            _link_handle: None,
        };
        let router = crate::http::router(Arc::new(gateway), None);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(crate::serve(listener, router));

        let cancel = json!({"op":"cancel","command_id":id(1)}).to_string();
        // Anonymous: 401 on read, watch upgrade, and exec.
        assert_eq!(
            http_raw(address, None, "GET", "external_orders", "").await,
            401
        );
        assert_eq!(
            http_raw(address, None, "GET", "external_orders/E1", "").await,
            401
        );
        assert_eq!(ws_upgrade_raw(address, None, "external_orders").await, 401);
        assert_eq!(
            ws_upgrade_raw(address, None, "external_orders/E1").await,
            401
        );
        assert_eq!(
            http_raw(address, None, "POST", "external_orders/E1", &cancel).await,
            401
        );

        // No right (dave): 403 on read, watch upgrade, and exec (even with invalid body).
        assert_eq!(
            http_raw(address, Some("dave"), "GET", "external_orders", "").await,
            403
        );
        assert_eq!(
            http_raw(address, Some("dave"), "GET", "external_orders/E1", "").await,
            403
        );
        assert_eq!(
            ws_upgrade_raw(address, Some("dave"), "external_orders").await,
            403
        );
        assert_eq!(
            ws_upgrade_raw(address, Some("dave"), "external_orders/E1").await,
            403
        );
        assert_eq!(
            ws_upgrade_raw(address, Some("dave"), "external_orders/NOPE").await,
            403
        );
        assert_eq!(
            http_raw(address, Some("dave"), "POST", "external_orders/E1", &cancel).await,
            403
        );
        assert_eq!(
            http_raw(
                address,
                Some("dave"),
                "POST",
                "external_orders/E1",
                "not-json"
            )
            .await,
            403
        );

        // Read-only grantee (carol): 200 on read, 101 on watch upgrade, 403 on exec.
        assert_eq!(
            http_raw(address, Some("carol"), "GET", "external_orders", "").await,
            200
        );
        assert_eq!(
            http_raw(address, Some("carol"), "GET", "external_orders/E1", "").await,
            200
        );
        assert_eq!(
            ws_upgrade_raw(address, Some("carol"), "external_orders").await,
            101
        );
        assert_eq!(
            ws_upgrade_raw(address, Some("carol"), "external_orders/E1").await,
            101
        );
        assert_eq!(
            http_raw(
                address,
                Some("carol"),
                "POST",
                "external_orders/E1",
                &cancel
            )
            .await,
            403
        );
        assert_eq!(
            http_raw(
                address,
                Some("carol"),
                "POST",
                "external_orders/E1",
                "not-json"
            )
            .await,
            403
        );

        // Engine received nothing from any unauthorized attempt.
        f.nothing_sent().await;

        // Owner (alice): 101 on watch upgrade, 202 on exec and engine receives cancel_external_order.
        assert_eq!(
            ws_upgrade_raw(address, Some("alice"), "external_orders").await,
            101
        );
        assert_eq!(
            ws_upgrade_raw(address, Some("alice"), "external_orders/E1").await,
            101
        );
        assert_eq!(
            http_raw(
                address,
                Some("alice"),
                "POST",
                "external_orders/E1",
                &cancel
            )
            .await,
            202
        );
        assert_eq!(f.sent().await["type"], "cancel_external_order");
    }

    #[tokio::test]
    async fn external_order_retry_after_unknown_invalid_state_and_other_refusal() {
        let mut f = Fixture::new().await;
        f.engine(&[
            ext_order("E1", "working", 100, Value::Null),
            ext_order("E2", "working", 200, Value::Null),
        ])
        .await;

        // Cancel A on E1 times out -> unknown.
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(1)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.engine(&[ext_order(
            "E1",
            "working",
            110,
            json!({"command_id":id(1),"state":"pending","reason":null}),
        )])
        .await;
        f.external_orders.deadline_expired(&id(1));

        let mut list_watch = f.watch("external_orders").await;
        let mut single_watch = f.watch("external_orders/E1").await;

        // Retry B on E1 -> engine refuses with invalid_state -> cancel reverts to A (unknown) with reason.
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(2)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        let _ = list_watch.rx.try_recv().unwrap();
        let _ = single_watch.rx.try_recv().unwrap();

        f.engine(&[json!({
            "v": 1,
            "type": "error",
            "command_id": id(2),
            "code": "invalid_state",
            "message": "order E1 is closed or a cancel is already in flight"
        })])
        .await;
        let rec = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(rec["cancel"]["command_id"], id(1));
        assert_eq!(rec["cancel"]["state"], "unknown");
        assert_eq!(
            rec["cancel"]["reason"],
            "invalid_state: order E1 is closed or a cancel is already in flight"
        );
        assert_eq!(list_watch.rx.try_recv().unwrap()["external_order"], rec);
        assert_eq!(single_watch.rx.try_recv().unwrap()["external_order"], rec);

        // Venue answers A later with rejected -> A's answer wins.
        f.engine(&[ext_order(
            "E1",
            "working",
            120,
            json!({"command_id":id(1),"state":"rejected","reason":"venue rejected A"}),
        )])
        .await;
        let answered = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(answered["cancel"]["command_id"], id(1));
        assert_eq!(answered["cancel"]["state"], "rejected");
        assert_eq!(answered["cancel"]["reason"], "venue rejected A");
        assert_eq!(
            list_watch.rx.try_recv().unwrap()["external_order"],
            answered
        );
        assert_eq!(
            single_watch.rx.try_recv().unwrap()["external_order"],
            answered
        );

        // Any other refusal of B (e.g. not_owned) after unknown A stays refused on B.
        let (status, _) = f
            .exec(
                "external_orders/E2",
                json!({"op":"cancel","command_id":id(3)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.external_orders.deadline_expired(&id(3));
        let (status, _) = f
            .exec(
                "external_orders/E2",
                json!({"op":"cancel","command_id":id(4)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.engine(&[json!({
            "v": 1,
            "type": "error",
            "command_id": id(4),
            "code": "not_owned",
            "message": "order E2 is not owned by TickBrew"
        })])
        .await;
        let refused = f.read("external_orders/E2").await["external_order"].clone();
        assert_eq!(refused["cancel"]["command_id"], id(4));
        assert_eq!(refused["cancel"]["state"], "refused");
        assert_eq!(
            refused["cancel"]["reason"],
            "not_owned: order E2 is not owned by TickBrew"
        );
    }

    #[tokio::test]
    async fn external_order_unconfirmed_retry_never_replaces_prior_unknown_cancel() {
        let mut f = Fixture::new().await;
        f.engine(&[
            ext_order("E1", "working", 100, Value::Null),
            ext_order("E2", "working", 105, Value::Null),
        ])
        .await;

        // E1: cancel A is confirmed pending and times out -> unknown.
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(1)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.engine(&[ext_order(
            "E1",
            "working",
            110,
            json!({"command_id":id(1),"state":"pending","reason":null}),
        )])
        .await;
        f.external_orders.deadline_expired(&id(1));

        // Retry B passes its deadline unanswered (engine never confirmed B) -> unknown too.
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(2)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.external_orders.deadline_expired(&id(2));

        let mut list_watch = f.watch("external_orders").await;
        let mut single_watch = f.watch("external_orders/E1").await;

        // Retry C replaces B.
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(3)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        let _ = list_watch.rx.try_recv().unwrap();
        let _ = single_watch.rx.try_recv().unwrap();

        // Engine refuses B and C with invalid_state -> record must restore A, never unconfirmed B.
        f.engine(&[
            json!({
                "v": 1,
                "type": "error",
                "command_id": id(2),
                "code": "invalid_state",
                "message": "order E1 already has a cancel in flight"
            }),
            json!({
                "v": 1,
                "type": "error",
                "command_id": id(3),
                "code": "invalid_state",
                "message": "order E1 already has a cancel in flight"
            }),
        ])
        .await;
        let rec = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(rec["cancel"]["command_id"], id(1));
        assert_eq!(rec["cancel"]["state"], "unknown");
        assert_eq!(
            rec["cancel"]["reason"],
            "invalid_state: order E1 already has a cancel in flight"
        );
        assert_eq!(list_watch.rx.try_recv().unwrap()["external_order"], rec);
        assert_eq!(single_watch.rx.try_recv().unwrap()["external_order"], rec);

        // Venue answers A later -> A's answer must win.
        f.engine(&[ext_order(
            "E1",
            "working",
            120,
            json!({"command_id":id(1),"state":"rejected","reason":"venue rejected A"}),
        )])
        .await;
        let answered = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(answered["cancel"]["command_id"], id(1));
        assert_eq!(answered["cancel"]["state"], "rejected");
        assert_eq!(answered["cancel"]["reason"], "venue rejected A");
        assert_eq!(
            list_watch.rx.try_recv().unwrap()["external_order"],
            answered
        );
        assert_eq!(
            single_watch.rx.try_recv().unwrap()["external_order"],
            answered
        );

        // E2: if the engine DID confirm retry B as pending before B timed out, C's invalid_state restores B.
        let (status, _) = f
            .exec(
                "external_orders/E2",
                json!({"op":"cancel","command_id":id(4)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.external_orders.deadline_expired(&id(4));

        let (status, _) = f
            .exec(
                "external_orders/E2",
                json!({"op":"cancel","command_id":id(5)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.engine(&[ext_order(
            "E2",
            "working",
            130,
            json!({"command_id":id(5),"state":"pending","reason":null}),
        )])
        .await;
        f.external_orders.deadline_expired(&id(5));

        let (status, _) = f
            .exec(
                "external_orders/E2",
                json!({"op":"cancel","command_id":id(6)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.engine(&[json!({
            "v": 1,
            "type": "error",
            "command_id": id(6),
            "code": "invalid_state",
            "message": "order E2 already has a cancel in flight"
        })])
        .await;
        let rec2 = f.read("external_orders/E2").await["external_order"].clone();
        assert_eq!(rec2["cancel"]["command_id"], id(5));
        assert_eq!(rec2["cancel"]["state"], "unknown");
    }

    #[tokio::test]
    async fn external_order_late_pending_for_superseded_retry_becomes_restored_cancel() {
        let mut f = Fixture::new().await;
        f.engine(&[ext_order("E1", "working", 100, Value::Null)])
            .await;

        // Cancel A is confirmed pending and times out -> unknown.
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(1)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.engine(&[ext_order(
            "E1",
            "working",
            110,
            json!({"command_id":id(1),"state":"pending","reason":null}),
        )])
        .await;
        f.external_orders.deadline_expired(&id(1));

        // Retry B passes its deadline unconfirmed -> unknown.
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(2)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.external_orders.deadline_expired(&id(2));

        let mut list_watch = f.watch("external_orders").await;
        let mut single_watch = f.watch("external_orders/E1").await;

        // Retry C replaces B.
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(3)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        let _ = list_watch.rx.try_recv().unwrap();
        let _ = single_watch.rx.try_recv().unwrap();

        // Engine's late pending for B arrives while C is waiting.
        f.engine(&[ext_order(
            "E1",
            "working",
            120,
            json!({"command_id":id(2),"state":"pending","reason":null}),
        )])
        .await;
        let waiting = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(waiting["cancel"]["command_id"], id(3));
        assert_eq!(waiting["cancel"]["state"], "pending");
        assert_eq!(list_watch.rx.try_recv().unwrap()["external_order"], waiting);
        assert_eq!(
            single_watch.rx.try_recv().unwrap()["external_order"],
            waiting
        );

        // Engine refuses C with invalid_state -> record goes back to B as unknown.
        f.engine(&[json!({
            "v": 1,
            "type": "error",
            "command_id": id(3),
            "code": "invalid_state",
            "message": "order E1 already has a cancel in flight"
        })])
        .await;
        let rec = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(rec["cancel"]["command_id"], id(2));
        assert_eq!(rec["cancel"]["state"], "unknown");
        assert_eq!(
            rec["cancel"]["reason"],
            "invalid_state: order E1 already has a cancel in flight"
        );
        assert_eq!(list_watch.rx.try_recv().unwrap()["external_order"], rec);
        assert_eq!(single_watch.rx.try_recv().unwrap()["external_order"], rec);

        // B's later answer arrives and wins.
        f.engine(&[ext_order(
            "E1",
            "working",
            130,
            json!({"command_id":id(2),"state":"rejected","reason":"venue rejected B"}),
        )])
        .await;
        let answered = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(answered["cancel"]["command_id"], id(2));
        assert_eq!(answered["cancel"]["state"], "rejected");
        assert_eq!(answered["cancel"]["reason"], "venue rejected B");
        assert_eq!(
            list_watch.rx.try_recv().unwrap()["external_order"],
            answered
        );
        assert_eq!(
            single_watch.rx.try_recv().unwrap()["external_order"],
            answered
        );
    }

    #[tokio::test]
    async fn external_order_answered_prior_cancel_is_not_restored_on_retry_invalid_state() {
        let mut f = Fixture::new().await;
        f.engine(&[ext_order("E1", "working", 100, Value::Null)])
            .await;

        // Cancel A is confirmed pending and times out -> unknown.
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(1)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        f.engine(&[ext_order(
            "E1",
            "working",
            110,
            json!({"command_id":id(1),"state":"pending","reason":null}),
        )])
        .await;
        f.external_orders.deadline_expired(&id(1));

        let mut list_watch = f.watch("external_orders").await;
        let mut single_watch = f.watch("external_orders/E1").await;

        // Retry B is waiting.
        let (status, _) = f
            .exec(
                "external_orders/E1",
                json!({"op":"cancel","command_id":id(2)}),
            )
            .await
            .unwrap();
        assert_eq!(status, 202);
        let _ = f.sent().await;
        let _ = list_watch.rx.try_recv().unwrap();
        let _ = single_watch.rx.try_recv().unwrap();

        // Engine answers A with rejected while B is waiting.
        f.engine(&[ext_order(
            "E1",
            "working",
            120,
            json!({"command_id":id(1),"state":"rejected","reason":"venue rejected A"}),
        )])
        .await;
        let waiting = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(waiting["cancel"]["command_id"], id(2));
        assert_eq!(waiting["cancel"]["state"], "pending");
        assert_eq!(list_watch.rx.try_recv().unwrap()["external_order"], waiting);
        assert_eq!(
            single_watch.rx.try_recv().unwrap()["external_order"],
            waiting
        );

        // Engine refuses B with invalid_state -> A was already answered, so record stays refused on B.
        f.engine(&[json!({
            "v": 1,
            "type": "error",
            "command_id": id(2),
            "code": "invalid_state",
            "message": "order E1 is closed"
        })])
        .await;
        let rec = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(rec["cancel"]["command_id"], id(2));
        assert_eq!(rec["cancel"]["state"], "refused");
        assert_eq!(rec["cancel"]["reason"], "invalid_state: order E1 is closed");
        assert_eq!(list_watch.rx.try_recv().unwrap()["external_order"], rec);
        assert_eq!(single_watch.rx.try_recv().unwrap()["external_order"], rec);
    }

    #[tokio::test]
    async fn external_order_canceled_and_expired_accept_late_fills_without_relisting() {
        let mut f = Fixture::new().await;
        f.engine(&[
            ext_order("E1", "working", 100, Value::Null),
            ext_order("E2", "working", 200, Value::Null),
            ext_order("E3", "working", 300, Value::Null),
            ext_order("E4", "working", 400, Value::Null),
            ext_order("E5", "working", 500, Value::Null),
        ])
        .await;
        let mut list_watch = f.watch("external_orders").await;
        let mut e1_watch = f.watch("external_orders/E1").await;
        let mut e2_watch = f.watch("external_orders/E2").await;
        let mut e3_watch = f.watch("external_orders/E3").await;
        let mut e4_watch = f.watch("external_orders/E4").await;
        let mut e5_watch = f.watch("external_orders/E5").await;

        let mut e1_canceled = ext_order("E1", "canceled", 110, Value::Null);
        e1_canceled["filled_qty"] = json!("2");
        let e2_expired = ext_order("E2", "expired", 210, Value::Null);
        let mut e3_filled = ext_order("E3", "filled", 310, Value::Null);
        e3_filled["filled_qty"] = json!("10");
        let e4_rejected = ext_order("E4", "rejected", 410, Value::Null);
        let mut e5_canceled = ext_order("E5", "canceled", 510, Value::Null);
        e5_canceled["filled_qty"] = json!("2");
        f.engine(&[e1_canceled, e2_expired, e3_filled, e4_rejected, e5_canceled])
            .await;

        while list_watch.rx.try_recv().is_ok() {}
        while e1_watch.rx.try_recv().is_ok() {}
        while e2_watch.rx.try_recv().is_ok() {}
        while e3_watch.rx.try_recv().is_ok() {}
        while e4_watch.rx.try_recv().is_ok() {}
        while e5_watch.rx.try_recv().is_ok() {}
        assert_eq!(
            f.read("external_orders").await["external_orders"],
            json!([])
        );

        // 1. Canceled accepts a later line with larger filled_qty (published on both topics, not relisted).
        let mut e1_more = ext_order("E1", "canceled", 120, Value::Null);
        e1_more["filled_qty"] = json!("5");
        f.engine(&[e1_more]).await;
        let got = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(got["state"], "canceled");
        assert_eq!(got["filled_qty"], "5");
        assert_eq!(list_watch.rx.try_recv().unwrap()["external_order"], got);
        assert_eq!(e1_watch.rx.try_recv().unwrap()["external_order"], got);
        assert_eq!(
            f.read("external_orders").await["external_orders"],
            json!([])
        );

        // 2. Canceled -> Filled (published on both topics, not relisted).
        let mut e1_filled = ext_order("E1", "filled", 130, Value::Null);
        e1_filled["filled_qty"] = json!("10");
        f.engine(&[e1_filled]).await;
        let got = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(got["state"], "filled");
        assert_eq!(got["filled_qty"], "10");
        assert_eq!(list_watch.rx.try_recv().unwrap()["external_order"], got);
        assert_eq!(e1_watch.rx.try_recv().unwrap()["external_order"], got);
        assert_eq!(
            f.read("external_orders").await["external_orders"],
            json!([])
        );

        // 3. Expired -> Filled (published on both topics, not relisted).
        let mut e2_filled = ext_order("E2", "filled", 220, Value::Null);
        e2_filled["filled_qty"] = json!("10");
        f.engine(&[e2_filled]).await;
        let got = f.read("external_orders/E2").await["external_order"].clone();
        assert_eq!(got["state"], "filled");
        assert_eq!(got["filled_qty"], "10");
        assert_eq!(list_watch.rx.try_recv().unwrap()["external_order"], got);
        assert_eq!(e2_watch.rx.try_recv().unwrap()["external_order"], got);
        assert_eq!(
            f.read("external_orders").await["external_orders"],
            json!([])
        );

        // 4. Numeric comparison: "10" > "2" on E5 (canceled).
        let mut e5_more = ext_order("E5", "canceled", 520, Value::Null);
        e5_more["filled_qty"] = json!("10");
        f.engine(&[e5_more]).await;
        let got = f.read("external_orders/E5").await["external_order"].clone();
        assert_eq!(got["state"], "canceled");
        assert_eq!(got["filled_qty"], "10");
        assert_eq!(list_watch.rx.try_recv().unwrap()["external_order"], got);
        assert_eq!(e5_watch.rx.try_recv().unwrap()["external_order"], got);
        assert_eq!(
            f.read("external_orders").await["external_orders"],
            json!([])
        );

        // 5. Any other later line for an ended order stays ignored:
        //    - filled order getting working/canceled
        //    - rejected order getting filled
        //    - canceled order getting working with same/smaller filled_qty
        let mut e5_same = ext_order("E5", "working", 530, Value::Null);
        e5_same["filled_qty"] = json!("10");
        let mut e4_late_fill = ext_order("E4", "filled", 420, Value::Null);
        e4_late_fill["filled_qty"] = json!("10");
        let e3_working = ext_order("E3", "working", 320, Value::Null);
        f.engine(&[e5_same, e4_late_fill, e3_working]).await;

        assert!(list_watch.rx.try_recv().is_err());
        assert!(e3_watch.rx.try_recv().is_err());
        assert!(e4_watch.rx.try_recv().is_err());
        assert!(e5_watch.rx.try_recv().is_err());
        assert_eq!(
            f.read("external_orders/E3").await["external_order"]["state"],
            "filled"
        );
        assert_eq!(
            f.read("external_orders/E4").await["external_order"]["state"],
            "rejected"
        );
        assert_eq!(
            f.read("external_orders/E5").await["external_order"]["state"],
            "canceled"
        );
        assert_eq!(
            f.read("external_orders").await["external_orders"],
            json!([])
        );
    }

    #[tokio::test]
    async fn external_order_first_seen_with_pending_cancel_shows_unknown_at_once() {
        let mut f = Fixture::new().await;
        let mut list_watch = f.watch("external_orders").await;

        // First seen after Gateway restart with cancel.state = pending -> immediately unknown.
        f.engine(&[
            ext_order(
                "E1",
                "working",
                100,
                json!({"command_id":id(1),"state":"pending","reason":null}),
            ),
            ext_order(
                "E2",
                "working",
                200,
                json!({"command_id":id(2),"state":"rejected","reason":"venue refused"}),
            ),
        ])
        .await;

        let e1 = f.read("external_orders/E1").await["external_order"].clone();
        assert_eq!(e1["cancel"]["command_id"], id(1));
        assert_eq!(e1["cancel"]["state"], "unknown");
        assert_eq!(e1["cancel"]["reason"], Value::Null);

        let e2 = f.read("external_orders/E2").await["external_order"].clone();
        assert_eq!(e2["cancel"]["command_id"], id(2));
        assert_eq!(e2["cancel"]["state"], "rejected");
        assert_eq!(e2["cancel"]["reason"], "venue refused");

        let ev1 = list_watch.rx.try_recv().unwrap();
        assert_eq!(ev1["external_order"]["order_id"], "E1");
        assert_eq!(ev1["external_order"]["cancel"]["state"], "unknown");
    }

    #[tokio::test]
    async fn external_orders_replay_drop_emits_last_unknown_to_single_watcher_only() {
        let mut f = Fixture::new().await;
        f.engine(&[
            ext_order("E1", "working", 100, Value::Null),
            ext_order("E2", "working", 200, Value::Null),
        ])
        .await;
        let mut list_watch = f.watch("external_orders").await;
        let mut e2_watch = f.watch("external_orders/E2").await;

        f.lose_link().await;
        // Drain link-loss unknown events.
        while list_watch.rx.try_recv().is_ok() {}
        let lost_e2 = e2_watch.rx.try_recv().unwrap();
        assert_eq!(lost_e2["type"], "external_order_update");
        assert_eq!(lost_e2["external_order"]["state"], "unknown");
        assert!(e2_watch.rx.try_recv().is_err());

        // Watcher attached while E2 is unknown also gets the drop update.
        let mut e2_late_watch = f.watch("external_orders/E2").await;
        assert_eq!(
            e2_late_watch.initial[0]["external_order"]["state"],
            "unknown"
        );

        // Reconnect replays only E1; E2 is dropped at replay_done.
        f.reconnect_replaying().await;
        f.engine(&[ext_order("E1", "working", 100, Value::Null)])
            .await;
        f.finish_replay().await;

        // Single watchers of E2 get one last external_order_update with state: "unknown", then nothing.
        let drop_msg = e2_watch.rx.try_recv().unwrap();
        assert_eq!(drop_msg["type"], "external_order_update");
        assert_eq!(drop_msg["external_order"]["order_id"], "E2");
        assert_eq!(drop_msg["external_order"]["state"], "unknown");
        assert!(e2_watch.rx.try_recv().is_err());

        let late_drop_msg = e2_late_watch.rx.try_recv().unwrap();
        assert_eq!(late_drop_msg["type"], "external_order_update");
        assert_eq!(late_drop_msg["external_order"]["order_id"], "E2");
        assert_eq!(late_drop_msg["external_order"]["state"], "unknown");
        assert!(e2_late_watch.rx.try_recv().is_err());

        // List watchers keep getting their snapshot (no E2 update).
        let mut list_msgs = Vec::new();
        while let Ok(msg) = list_watch.rx.try_recv() {
            list_msgs.push((*msg).clone());
        }
        assert!(
            list_msgs
                .iter()
                .all(|m| m["external_order"]["order_id"] != "E2"),
            "list watchers should get snapshot, not an E2 drop update: {list_msgs:?}"
        );
        let last = list_msgs.last().unwrap();
        assert_eq!(last["type"], "snapshot");
        assert_eq!(last["external_orders"].as_array().unwrap().len(), 1);
        assert_eq!(last["external_orders"][0]["order_id"], "E1");

        // Subsequent link loss and replay emit nothing further to E2's watchers.
        f.lose_link().await;
        f.reconnect().await;
        assert!(e2_watch.rx.try_recv().is_err());
        assert!(e2_late_watch.rx.try_recv().is_err());
    }

    fn link_line(state: &str, connected: bool, ts_event: u64) -> Value {
        json!({"v":1,"type":"account_link","account":"SIM-001","state":state,
            "connected":connected,"ts_event":ts_event})
    }

    fn link_message(state: &str, connected: bool, ts_event: u64) -> Value {
        json!({"type":"link","path":ACCOUNT,"state":state,"connected":connected,"ts_event":ts_event})
    }

    impl Fixture {
        async fn read_account(&self) -> Value {
            let caller = Caller {
                user: "alice".into(),
            };
            self.adapter.read(&caller, BASE, "").await.unwrap()
        }

        /// The bodies of the account, `positions`, `raw_positions` and `orders`, in that order.
        async fn bodies_with_link(&self) -> Vec<Value> {
            vec![
                self.read_account().await,
                self.read("positions").await,
                self.read("raw_positions").await,
                self.read("orders").await,
            ]
        }
    }

    #[tokio::test]
    async fn the_link_is_read_as_the_engine_reported_it() {
        let mut f = Fixture::new().await;
        let caller = Caller {
            user: "alice".into(),
        };
        let missing = f
            .adapter
            .read(&caller, &format!("{BASE}/link"), "")
            .await
            .unwrap_err();
        assert_eq!(
            (
                missing.status.as_u16(),
                missing.code,
                missing.message.as_str()
            ),
            (404, "not_found", "no link reported yet")
        );
        f.engine(&[link_line("current", false, 5)]).await;
        assert_eq!(
            f.read("link").await,
            json!({"path":ACCOUNT,"state":"current","connected":false,"ts_event":5})
        );
        f.engine(&[link_line("incomplete", true, 6)]).await;
        assert_eq!(
            f.read("link").await,
            json!({"path":ACCOUNT,"state":"incomplete","connected":true,"ts_event":6})
        );
    }

    #[tokio::test]
    async fn a_link_watch_gets_the_last_value_then_each_change_and_no_repeat() {
        let mut f = Fixture::new().await;
        let mut early = f.watch("link").await;
        assert!(early.initial.is_empty());
        f.engine(&[link_line("catching_up", true, 5)]).await;
        assert_eq!(
            *early.rx.try_recv().unwrap(),
            link_message("catching_up", true, 5)
        );

        let mut late = f.watch("link").await;
        assert_eq!(late.initial, vec![link_message("catching_up", true, 5)]);
        f.engine(&[link_line("catching_up", true, 5)]).await;
        assert!(early.rx.try_recv().is_err());
        assert!(late.rx.try_recv().is_err());
        f.engine(&[link_line("current", true, 6)]).await;
        assert_eq!(
            *early.rx.try_recv().unwrap(),
            link_message("current", true, 6)
        );
        assert_eq!(
            *late.rx.try_recv().unwrap(),
            link_message("current", true, 6)
        );
    }

    #[tokio::test]
    async fn a_lost_engine_link_makes_the_venue_link_unknown_once() {
        let mut f = Fixture::new().await;
        f.engine(&[link_line("current", true, 5)]).await;
        let mut watch = f.watch("link").await;
        f.lose_link().await;
        assert_eq!(
            *watch.rx.try_recv().unwrap(),
            link_message("unknown", false, 5)
        );
        assert!(watch.rx.try_recv().is_err(), "published once");
        assert_eq!(
            f.read("link").await,
            json!({"path":ACCOUNT,"state":"unknown","connected":false,"ts_event":5})
        );
        assert_eq!(
            f.read("positions").await["link"],
            json!({"state":"unknown","connected":false,"ts_event":5})
        );

        f.reconnect().await;
        f.engine(&[link_line("current", true, 5)]).await;
        assert_eq!(
            *watch.rx.try_recv().unwrap(),
            link_message("current", true, 5)
        );
        assert_eq!(f.read("link").await["state"], "current");
    }

    #[tokio::test]
    async fn a_lost_engine_link_is_told_once_for_an_account_without_a_venue_link() {
        let mut f = Fixture::new().await;
        let caller = Caller {
            user: "alice".into(),
        };
        // Before any loss a simulated account has no link at all.
        let missing = f
            .adapter
            .read(&caller, &format!("{BASE}/link"), "")
            .await
            .unwrap_err();
        assert_eq!(missing.status.as_u16(), 404);
        for body in f.bodies_with_link().await {
            assert!(body.get("link").is_none(), "{body}");
        }
        let mut early = f.watch("link").await;
        assert!(early.initial.is_empty());

        let before = crate::orders::now_ns();
        f.lose_link().await;
        let after = crate::orders::now_ns();

        let message = early.rx.try_recv().expect("the loss is published");
        let ts = message["ts_event"].as_u64().unwrap();
        assert!((before..=after).contains(&ts), "time of the loss: {ts}");
        assert_eq!(*message, link_message("unknown", false, ts));
        assert!(early.rx.try_recv().is_err(), "published once");
        assert_eq!(
            f.read("link").await,
            json!({"path":ACCOUNT,"state":"unknown","connected":false,"ts_event":ts})
        );
        let mut late = f.watch("link").await;
        assert_eq!(late.initial, vec![link_message("unknown", false, ts)]);
        let lost = json!({"state":"unknown","connected":false,"ts_event":ts});
        for body in f.bodies_with_link().await {
            assert_eq!(body["link"], lost, "{body}");
        }

        f.directory.links_lost();
        assert!(early.rx.try_recv().is_err(), "a second call is silent");
        assert!(late.rx.try_recv().is_err(), "a second call is silent");
        assert_eq!(f.directory.link("SIM-001"), Some(lost));
    }

    #[tokio::test]
    async fn a_new_engine_connection_ends_the_link_told_at_a_loss() {
        let mut f = Fixture::new().await;
        let caller = Caller {
            user: "alice".into(),
        };
        f.lose_link().await;
        assert_eq!(f.read("link").await["state"], "unknown");

        f.reconnect().await;
        f.engine(&[]).await;
        let missing = f
            .adapter
            .read(&caller, &format!("{BASE}/link"), "")
            .await
            .unwrap_err();
        assert_eq!(missing.status.as_u16(), 404);
        for body in f.bodies_with_link().await {
            assert!(body.get("link").is_none(), "{body}");
        }
        let mut watch = f.watch("link").await;
        assert!(watch.initial.is_empty());

        // The next loss is told again, with its own time.
        let before = crate::orders::now_ns();
        f.lose_link().await;
        let message = watch.rx.try_recv().expect("the loss is published");
        let ts = message["ts_event"].as_u64().unwrap();
        assert!(ts >= before, "time of the second loss: {ts}");
        assert_eq!(*message, link_message("unknown", false, ts));
    }

    #[tokio::test]
    async fn the_link_told_at_a_loss_follows_renames_before_and_after_it() {
        let mut f = Fixture::new().await;
        let caller = Caller {
            user: "alice".into(),
        };
        let rename = |directory: &Directory, number: &str| {
            let info = tickbrew_proto::AccountInfo {
                account: "SIM-001".into(),
                adapter: "sim".into(),
                broker: "TickBrew".into(),
                environment: "sim".into(),
                number: number.into(),
                oms: "hedging".into(),
                currency: "USD".into(),
            };
            directory.announce(&info, &[]);
        };
        rename(&f.directory, "BEFORE");
        let before_path = "adapter:/sim/TickBrew/sim/BEFORE";
        let mut watch = f
            .adapter
            .watch(&caller, "/sim/TickBrew/sim/BEFORE/link")
            .await
            .unwrap();

        f.lose_link().await;
        let message = watch.rx.try_recv().expect("the loss is published");
        let ts = message["ts_event"].as_u64().unwrap();
        assert_eq!(
            *message,
            json!({"type":"link","path":before_path,"state":"unknown","connected":false,"ts_event":ts})
        );
        assert!(watch.rx.try_recv().is_err(), "published once");

        rename(&f.directory, "AFTER");
        let after_path = "adapter:/sim/TickBrew/sim/AFTER";
        assert_eq!(
            f.adapter
                .read(&caller, "/sim/TickBrew/sim/AFTER/link", "")
                .await
                .unwrap(),
            json!({"path":after_path,"state":"unknown","connected":false,"ts_event":ts})
        );
        let renamed = f
            .adapter
            .watch(&caller, "/sim/TickBrew/sim/AFTER/link")
            .await
            .unwrap();
        assert_eq!(
            renamed.initial,
            vec![
                json!({"type":"link","path":after_path,"state":"unknown","connected":false,"ts_event":ts})
            ]
        );
    }

    #[tokio::test]
    async fn the_link_follows_an_account_rename() {
        let mut f = Fixture::new().await;
        let caller = Caller {
            user: "alice".into(),
        };
        f.engine(&[link_line("current", true, 5)]).await;
        let mut old_watch = f.watch("link").await;
        assert_eq!(old_watch.initial, vec![link_message("current", true, 5)]);

        let new_account = "adapter:/sim/TickBrew/sim/NEW";
        let new_base = "/sim/TickBrew/sim/NEW";
        let renamed = json!({"v":1,"type":"account_update","account":{"account":"SIM-001",
            "adapter":"sim","broker":"TickBrew","environment":"sim","number":"NEW","oms":"hedging",
            "currency":"USD"},"instruments":[{"symbol":"SYN","kind":"cfd","tick_size":"0.01",
            "price_precision":2,"size_increment":"1","size_precision":0,"quote_currency":"USD",
            "lot_size":null,"description":null,"attributes":{},"accounts":["SIM-001"]}]});
        let apply_after_rename = |lines: &[Value], seq: u64| {
            let mut text = String::new();
            for line in lines {
                text.push_str(&format!("{line}\n"));
            }
            let marker = json!({"v":1,"type":"account_balance","account":"SIM-001",
                "currency":"USD","balance":"1","ts_event":seq});
            text.push_str(&format!("{marker}\n"));
            text
        };

        let text = apply_after_rename(&[renamed], 999);
        f.to_gateway.write_all(text.as_bytes()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while f
                .directory
                .balance(new_account)
                .is_none_or(|b| b["ts_event"] != 999)
            {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("rename applied");
        assert!(
            old_watch.rx.try_recv().is_err(),
            "rename alone publishes no link change"
        );

        let expected_link = json!({"state":"current","connected":true,"ts_event":5});
        assert_eq!(
            f.adapter
                .read(&caller, &format!("{new_base}/link"), "")
                .await
                .unwrap(),
            json!({"path":new_account,"state":"current","connected":true,"ts_event":5})
        );
        for sub in [
            new_base.to_owned(),
            format!("{new_base}/positions"),
            format!("{new_base}/raw_positions"),
            format!("{new_base}/orders"),
        ] {
            let body = f.adapter.read(&caller, &sub, "").await.unwrap();
            assert_eq!(body["link"], expected_link, "body for {sub}: {body}");
        }

        let old_link_err = f
            .adapter
            .read(&caller, &format!("{BASE}/link"), "")
            .await
            .unwrap_err();
        let old_balance_err = f
            .adapter
            .read(&caller, &format!("{BASE}/balance"), "")
            .await
            .unwrap_err();
        assert_eq!(
            (
                old_link_err.status.as_u16(),
                old_link_err.code,
                old_link_err.message.as_str()
            ),
            (
                404,
                "not_found",
                format!("unknown account {ACCOUNT}").as_str()
            )
        );
        assert_eq!(
            (old_link_err.status, old_link_err.code, old_link_err.message),
            (
                old_balance_err.status,
                old_balance_err.code,
                old_balance_err.message
            )
        );
        let old_watch_err = f
            .adapter
            .watch(&caller, &format!("{BASE}/link"))
            .await
            .err()
            .expect("watch on old link path must fail");
        let old_balance_watch_err = f
            .adapter
            .watch(&caller, &format!("{BASE}/balance"))
            .await
            .err()
            .expect("watch on old balance path must fail");
        assert_eq!(
            (
                old_watch_err.status,
                old_watch_err.code,
                old_watch_err.message
            ),
            (
                old_balance_watch_err.status,
                old_balance_watch_err.code,
                old_balance_watch_err.message
            )
        );

        let mut new_watch = f
            .adapter
            .watch(&caller, &format!("{new_base}/link"))
            .await
            .unwrap();
        assert_eq!(
            new_watch.initial,
            vec![
                json!({"type":"link","path":new_account,"state":"current","connected":true,"ts_event":5})
            ]
        );

        let text = apply_after_rename(&[link_line("incomplete", false, 6)], 1000);
        f.to_gateway.write_all(text.as_bytes()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while f
                .directory
                .balance(new_account)
                .is_none_or(|b| b["ts_event"] != 1000)
            {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("post-rename link change applied");
        let changed = json!({"type":"link","path":new_account,"state":"incomplete","connected":false,"ts_event":6});
        assert_eq!(*new_watch.rx.try_recv().unwrap(), changed);
        assert_eq!(*old_watch.rx.try_recv().unwrap(), changed);
        assert_eq!(
            f.adapter
                .read(&caller, &format!("{new_base}/link"), "")
                .await
                .unwrap(),
            json!({"path":new_account,"state":"incomplete","connected":false,"ts_event":6})
        );

        f.lose_link().await;
        let lost = json!({"type":"link","path":new_account,"state":"unknown","connected":false,"ts_event":6});
        assert_eq!(*new_watch.rx.try_recv().unwrap(), lost);
        assert!(
            new_watch.rx.try_recv().is_err(),
            "published once on new watch"
        );
        assert_eq!(*old_watch.rx.try_recv().unwrap(), lost);
        assert!(
            old_watch.rx.try_recv().is_err(),
            "published once on old watch"
        );
        assert_eq!(
            f.adapter
                .read(&caller, &format!("{new_base}/link"), "")
                .await
                .unwrap(),
            json!({"path":new_account,"state":"unknown","connected":false,"ts_event":6})
        );
        let lost_link = json!({"state":"unknown","connected":false,"ts_event":6});
        for sub in [
            new_base.to_owned(),
            format!("{new_base}/positions"),
            format!("{new_base}/raw_positions"),
            format!("{new_base}/orders"),
        ] {
            let body = f.adapter.read(&caller, &sub, "").await.unwrap();
            assert_eq!(body["link"], lost_link, "lost body for {sub}: {body}");
        }
    }

    /// The engine's side of the socket under a second handle: it writes without yielding to the Gateway's
    /// tasks, and `shutdown(Read)` on it makes the Gateway's next write fail while the engine can still write.
    fn peer_socket(
        from_gateway: &mut Lines<BufReader<OwnedReadHalf>>,
    ) -> std::os::unix::net::UnixStream {
        use std::os::fd::AsFd;
        let half = from_gateway.get_mut().get_mut();
        let socket: &tokio::net::UnixStream = half.as_ref();
        socket.as_fd().try_clone_to_owned().unwrap().into()
    }

    /// Writes `line(n)` every few milliseconds until the Gateway closes its side.
    async fn keep_sending(mut peer: std::os::unix::net::UnixStream, line: impl Fn(u64) -> Value) {
        use std::io::Write;
        for n in 0.. {
            if peer.write_all(format!("{}\n", line(n)).as_bytes()).is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn a_failed_write_declares_the_loss_once_after_the_last_line_of_the_engine() {
        use std::io::Write;
        for round in 0..30 {
            let mut f = Fixture::new().await;
            f.engine(&[link_line("current", true, 5)]).await;
            let mut watch = f.watch("link").await;
            let Fixture {
                link,
                directory,
                to_gateway,
                mut from_gateway,
                ..
            } = f;
            let mut peer = peer_socket(&mut from_gateway);
            // Nothing yields between these writes and the failing one: the Gateway has not read them yet.
            let last = format!(
                "{}\n{}\n",
                link_line("incomplete", true, 6),
                link_line("catching_up", true, 7)
            );
            peer.write_all(last.as_bytes()).unwrap();
            // Either the engine is gone, or it only stopped reading and keeps its write side open.
            let _open = if round % 2 == 0 {
                drop((to_gateway, from_gateway, peer));
                None
            } else {
                peer.shutdown(std::net::Shutdown::Read).unwrap();
                Some((to_gateway, from_gateway, peer))
            };
            assert!(link.send_line("{}".into()), "round {round}");

            for expected in [
                link_message("incomplete", true, 6),
                link_message("catching_up", true, 7),
                link_message("unknown", false, 7),
            ] {
                let got = tokio::time::timeout(Duration::from_secs(2), watch.rx.recv())
                    .await
                    .expect("a link message")
                    .unwrap();
                assert_eq!(*got, expected, "round {round}");
            }
            assert!(
                tokio::time::timeout(Duration::from_millis(100), watch.rx.recv())
                    .await
                    .is_err(),
                "nothing after unknown, round {round}"
            );
            assert_eq!(
                directory.link("SIM-001"),
                Some(json!({"state":"unknown","connected":false,"ts_event":7})),
                "round {round}"
            );
            assert!(!link.send_line("{}".into()), "round {round}");
        }
    }

    #[tokio::test]
    async fn an_engine_that_stops_reading_but_keeps_sending_loses_the_link_within_the_bound() {
        let mut f = Fixture::new().await;
        f.engine(&[link_line("current", true, 5)]).await;
        let mut watch = f.watch("link").await;
        let peer = peer_socket(&mut f.from_gateway);
        peer.shutdown(std::net::Shutdown::Read).unwrap();
        assert!(f.link.send_line("{}".into()));
        // The send returns only when the Gateway has closed the socket: it stopped reading.
        tokio::time::timeout(
            Duration::from_secs(2),
            keep_sending(peer, |n| link_line("current", true, 10 + n)),
        )
        .await
        .expect("the link is still read");

        assert_eq!(f.read("link").await["state"], "unknown");
        assert!(!f.orders.link_is_up());
        let mut last = None;
        while let Ok(message) = watch.rx.try_recv() {
            last = Some(message);
        }
        assert_eq!(last.expect("link messages")["state"], "unknown");
    }

    #[tokio::test]
    async fn a_command_after_a_failed_write_is_refused_before_the_loss_is_declared() {
        const WATCHED: [&str; 5] = [
            "orders",
            "orders/0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c0001",
            "external_orders",
            "external_orders/E1",
            "positions",
        ];
        let mut f = Fixture::new().await;
        f.engine(&[
            ext_order("E1", "working", 100, Value::Null),
            position("opened", "P1", "2", 10, None),
        ])
        .await;
        f.exec(
            "external_orders/E1",
            json!({"op":"cancel","command_id":id(9)}),
        )
        .await
        .unwrap();
        f.sent().await;
        f.engine_refuses(&id(9)).await;
        let limit = json!({"op":"submit","command_id":id(1),"instrument":"cfd/SYN","side":"sell",
            "order_type":"limit","quantity":"2","price":"101.00"});
        f.exec("orders", limit).await.unwrap();
        f.sent().await;
        f.engine(&[
            json!({"v":1,"type":"order_event","event":"accepted","status":"accepted",
            "command_id":id(1),"account":"SIM-001","symbol":"SYN","client_order_id":"O-1",
            "filled_qty":"0","ts_event":20,"ts_init":20}),
        ])
        .await;

        let mut watches = Vec::new();
        let mut before = Vec::new();
        for tail in WATCHED {
            watches.push(f.watch(tail).await);
            before.push(f.read(tail).await);
        }
        assert_eq!(
            before[3]["external_order"]["cancel"]["state"],
            json!("refused")
        );

        let peer = peer_socket(&mut f.from_gateway);
        peer.shutdown(std::net::Shutdown::Read).unwrap();
        // The engine keeps sending, so the Gateway is still reading its last lines.
        let engine = tokio::spawn(keep_sending(
            peer,
            |n| json!({"v":1,"type":"pong","nonce":n}),
        ));
        tokio::time::timeout(Duration::from_millis(500), async {
            while f.link.send_line("{}".into()) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the write fails");

        let order = format!("orders/{}", id(1));
        let commands = [
            (
                "orders".to_owned(),
                json!({"op":"submit","command_id":id(2),"instrument":"cfd/SYN","side":"sell",
                    "order_type":"market","quantity":"1"}),
            ),
            ("positions/P1".to_owned(), close(&id(3))),
            (order.clone(), json!({"op":"cancel","command_id":id(4)})),
            (
                order,
                json!({"op":"modify","command_id":id(5),"price":"102.00"}),
            ),
            (
                "external_orders/E1".to_owned(),
                json!({"op":"cancel","command_id":id(6)}),
            ),
        ];
        let refused = Err((503, "engine_unavailable".to_owned()));
        // The second round is the retry: the same answer, as nothing was recorded the first time.
        for round in 0..2 {
            for (tail, body) in &commands {
                assert_eq!(
                    f.exec(tail, body.clone()).await,
                    refused,
                    "{tail} {body} round {round}"
                );
            }
        }
        for ((tail, before), watch) in WATCHED.iter().zip(&before).zip(&mut watches) {
            // The loss is not declared yet: every record still reads as it did.
            assert_eq!(&f.read(tail).await, before, "{tail}");
            assert!(watch.rx.try_recv().is_err(), "{tail}: nothing published");
        }
        for n in 2..=6 {
            assert!(
                f.orders
                    .reserve_clx(&id(n), vec!["sim/TickBrew/sim/SIM-001".into()]),
                "{n} is not reserved"
            );
        }

        tokio::time::timeout(Duration::from_secs(2), engine)
            .await
            .expect("the link is lost")
            .unwrap();
        assert_eq!(f.order(&id(1)).await["state"], "unknown");
        assert_eq!(f.order(&id(1)).await["commands"], json!([]));
        let external = f.read("external_orders/E1").await;
        assert_eq!(external["external_order"]["state"], "unknown");
        assert_eq!(
            external["external_order"]["cancel"],
            before[3]["external_order"]["cancel"]
        );
        assert_eq!(
            f.read("orders").await["orders"].as_array().unwrap().len(),
            1
        );
    }

    #[tokio::test]
    async fn read_bodies_carry_the_link_only_when_the_account_has_one() {
        let mut f = Fixture::new().await;
        let today = vec![
            json!({"path":ACCOUNT,"adapter":"sim","broker":"TickBrew","environment":"sim",
                "account":"SIM-001","owner":"alice","oms":"hedging","currency":"USD","grants":[]}),
            json!({"positions":[]}),
            json!({"positions":[]}),
            json!({"orders":[]}),
        ];
        assert_eq!(f.bodies_with_link().await, today);

        let mut watches = [
            f.watch("positions").await,
            f.watch("raw_positions").await,
            f.watch("orders").await,
        ];
        f.engine(&[link_line("catching_up", false, 7)]).await;
        let expected: Vec<Value> = today
            .into_iter()
            .map(|mut body| {
                body["link"] = json!({"state":"catching_up","connected":false,"ts_event":7});
                body
            })
            .collect();
        assert_eq!(f.bodies_with_link().await, expected);
        for watch in &mut watches {
            assert!(watch.initial[0].get("link").is_none());
            assert!(watch.rx.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn the_link_needs_and_refuses_what_the_balance_does() {
        let f = Fixture::new().await;
        for op in [Op::Read, Op::Watch] {
            for tail in ["link", "balance"] {
                assert!(
                    matches!(
                        f.adapter.requirement(&format!("{BASE}/{tail}"), op, None),
                        Ok(Requirement::Right(Right::Read))
                    ),
                    "{tail}"
                );
            }
        }
        let body = submit(&id(1), "1");
        for tail in ["link", "balance"] {
            assert!(matches!(
                f.adapter
                    .requirement(&format!("{BASE}/{tail}"), Op::Exec, Some(&body)),
                Ok(Requirement::Right(Right::Execute))
            ));
        }
        let on_balance = f.exec("balance", body.clone()).await;
        assert_eq!(on_balance, Err((400, "invalid".to_owned())));
        assert_eq!(f.exec("link", body).await, on_balance);
    }

    /// The link line is part of the replay: it must not end it before the external orders arrive.
    #[tokio::test]
    async fn a_replayed_link_line_keeps_unknown_external_orders() {
        let mut f = Fixture::new().await;
        let external = json!({"v":1,"type":"external_order","account":"SIM-001","symbol":"SYN",
            "order_id":"E1","venue_order_id":"801","owner":"external","side":"buy",
            "order_type":"limit","quantity":"1","filled_qty":"0","price":"1","trigger_price":null,
            "state":"working","reduce_only":false,"cancel":null,"ts_event":1});
        f.engine(std::slice::from_ref(&external)).await;
        f.lose_link().await;
        f.reconnect_replaying().await;
        f.engine(&[link_line("current", true, 5)]).await;
        let listed = f.read("external_orders").await;
        assert_eq!(listed["external_orders"][0]["order_id"], "E1", "{listed}");
    }

    const EXPIRED: &str = "the command expired before the engine started it";

    fn expired(command_id: &str) -> Value {
        json!({"v":1,"type":"error","command_id":command_id,"code":"expired","message":EXPIRED})
    }

    fn me() -> Caller {
        Caller {
            user: "alice".into(),
        }
    }

    fn limit_submit(command_id: &str) -> Value {
        json!({"op":"submit","command_id":command_id,"instrument":"cfd/SYN","side":"sell",
            "order_type":"limit","quantity":"1","price":"100.00"})
    }

    /// `expires_at` is `limit` after an instant between `asked` and now.
    fn assert_expires(line: &Value, asked: u64, limit: Duration) {
        let at = line["expires_at"]
            .as_u64()
            .unwrap_or_else(|| panic!("no expires_at: {line}"));
        let limit = u64::try_from(limit.as_nanos()).unwrap();
        assert!(
            at >= asked + limit && at <= tickbrew_proto::host_clock_ns() + limit,
            "{line} asked at {asked}"
        );
    }

    #[tokio::test]
    async fn every_command_but_a_cancel_carries_the_limit_it_is_shown_unknown_by() {
        let mut f = Fixture::new().await;
        let order_limit = Duration::from_secs(60);
        let clock = tickbrew_proto::host_clock_ns;

        let asked = clock();
        f.exec("orders", limit_submit(&id(1))).await.unwrap();
        assert_expires(&f.sent().await, asked, order_limit);

        f.engine(&[leg_event(&id(1), "O-1", "accepted", "0", 20)])
            .await;
        let order = format!("orders/{}", id(1));
        let asked = clock();
        f.exec(
            &order,
            json!({"op":"modify","command_id":id(2),"price":"101.00"}),
        )
        .await
        .unwrap();
        assert_expires(&f.sent().await, asked, order_limit);

        f.exec(&order, json!({"op":"cancel","command_id":id(3)}))
            .await
            .unwrap();
        let cancel = f.sent().await;
        assert!(cancel.get("expires_at").is_none(), "{cancel}");

        f.engine(&[position("opened", "P9", "1", 10, None)]).await;
        let asked = clock();
        f.exec("positions/P9", json!({"op":"close","command_id":id(4)}))
            .await
            .unwrap();
        assert_expires(&f.sent().await, asked, order_limit);

        f.engine(&[settings("netting"), mixed()]).await;
        let virtual_path = format!("positions/{VID}");
        let asked = clock();
        f.exec(
            &virtual_path,
            json!({"op":"keep","command_id":id(5),"side":"long"}),
        )
        .await
        .unwrap();
        assert_expires(&f.sent().await, asked, order_limit);
        f.engine_refuses(&id(5)).await;
        let asked = clock();
        f.exec(&virtual_path, json!({"op":"close","command_id":id(6)}))
            .await
            .unwrap();
        assert_expires(&f.sent().await, asked, order_limit);

        // Settings: the settings deadline.
        let adapter = f.adapter.clone();
        let asked = clock();
        let body = json!({"op":"set","command_id":id(7),"settings":{"warnings_confirm":"off"}});
        let request =
            tokio::spawn(
                async move { adapter.exec(&me(), &format!("{BASE}/settings"), body).await },
            );
        assert_expires(&f.sent().await, asked, Duration::from_secs(5));
        f.engine(&[expired(&id(7))]).await;
        let _ = request.await.unwrap();

        // Panic close: here its reply deadline is shorter than the idle timeout.
        let adapter = f.adapter.clone();
        let asked = clock();
        let body = json!({"op":"panic_close","command_id":id(8)});
        let request = tokio::spawn(async move { adapter.exec(&me(), BASE, body).await });
        assert_expires(&f.sent().await, asked, Duration::from_secs(5));
        f.engine(&[expired(&id(8))]).await;
        let _ = request.await.unwrap();
    }

    #[tokio::test]
    async fn an_expired_answer_to_settings_and_panic_close_is_a_refusal() {
        let mut f = Fixture::new().await;
        let adapter = f.adapter.clone();
        let body = json!({"op":"set","command_id":id(1),"settings":{"warnings_confirm":"off"}});
        let request =
            tokio::spawn(
                async move { adapter.exec(&me(), &format!("{BASE}/settings"), body).await },
            );
        f.sent().await;
        f.engine(&[expired(&id(1))]).await;
        let Err(error) = request.await.unwrap() else {
            panic!("expired settings must be refused");
        };
        assert_eq!(
            (error.status.as_u16(), error.code, error.message.as_str()),
            (409, "expired", EXPIRED)
        );

        let adapter = f.adapter.clone();
        let body = json!({"op":"panic_close","command_id":id(2)});
        let request = tokio::spawn(async move { adapter.exec(&me(), BASE, body).await });
        f.sent().await;
        f.engine(&[expired(&id(2))]).await;
        let reply = request.await.unwrap().unwrap().body;
        assert_eq!(reply["complete"], false);
        assert_eq!(reply["reason"], format!("expired: {EXPIRED}"));
    }

    #[tokio::test]
    async fn an_expired_answer_refuses_also_a_command_already_shown_unknown() {
        let mut f = Fixture::new().await;
        let reason = format!("expired: {EXPIRED}");

        // Submit.
        f.exec("orders", limit_submit(&id(1))).await.unwrap();
        f.sent().await;
        f.orders.deadline_expired(&id(1));
        assert_eq!(f.order(&id(1)).await["state"], "unknown");
        f.engine(&[expired(&id(1))]).await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["state"], "refused", "{order}");
        assert_eq!(order["reason"], reason);
        assert_eq!(order["late"], true);

        // Modify: the command is refused, the order stays as it was.
        f.exec("orders", limit_submit(&id(2))).await.unwrap();
        f.sent().await;
        f.engine(&[leg_event(&id(2), "O-2", "accepted", "0", 20)])
            .await;
        f.exec(
            &format!("orders/{}", id(2)),
            json!({"op":"modify","command_id":id(3),"price":"101.00"}),
        )
        .await
        .unwrap();
        f.sent().await;
        f.orders.command_deadline_expired(&id(3));
        f.engine(&[expired(&id(3))]).await;
        let order = f.order(&id(2)).await;
        assert_eq!(order["state"], "accepted", "{order}");
        assert_eq!(order["commands"][0]["state"], "refused", "{order}");
        assert_eq!(order["commands"][0]["reason"], reason);

        // Close of a real position: refused, and the position can be closed again.
        f.engine(&[position("opened", "P9", "1", 10, None)]).await;
        let close = |n| json!({"op":"close","command_id":id(n)});
        f.exec("positions/P9", close(4)).await.unwrap();
        f.sent().await;
        f.orders.deadline_expired(&id(4));
        f.engine(&[expired(&id(4))]).await;
        let order = f.order(&id(4)).await;
        assert_eq!(order["state"], "refused", "{order}");
        assert_eq!(order["reason"], reason);
        assert_eq!(f.exec("positions/P9", close(5)).await.unwrap().0, 202);
        f.sent().await;

        // Keep: an intent that never got its plan.
        f.engine(&[settings("netting"), mixed()]).await;
        let virtual_path = format!("positions/{VID}");
        f.exec(
            &virtual_path,
            json!({"op":"keep","command_id":id(6),"side":"long"}),
        )
        .await
        .unwrap();
        f.sent().await;
        f.orders.deadline_expired(&id(6));
        f.engine(&[expired(&id(6))]).await;
        let order = f.order(&id(6)).await;
        assert_eq!(order["state"], "refused", "{order}");
        assert_eq!(order["reason"], reason);
        // No plan was made, so there is no intent to show.
        assert!(order.get("netting").is_none(), "{order}");
    }

    #[tokio::test]
    async fn an_expired_refusal_answered_to_query_command_refuses_the_order() {
        let mut f = Fixture::new().await;
        f.exec("orders", limit_submit(&id(1))).await.unwrap();
        f.sent().await;
        f.lose_link().await;
        f.reconnect_replaying().await;
        f.to_gateway
            .write_all(b"{\"v\":1,\"type\":\"replay_done\"}\n")
            .await
            .unwrap();
        assert_eq!(f.sent().await["type"], "query_command");
        f.engine(&[
            json!({"v":1,"type":"command_status","command_id":id(1),"account":"SIM-001",
            "state":"refused","code":"expired","message":EXPIRED}),
        ])
        .await;
        let order = f.order(&id(1)).await;
        assert_eq!(order["state"], "refused", "{order}");
        assert_eq!(order["reason"], format!("expired: {EXPIRED}"));
    }
}
