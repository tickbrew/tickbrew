//! Pure tests of the stores, types, order marks, and feeds against fake transports.

mod fake;

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use fake::{Seen, Step, serve, text, within, ws};
use serde_json::{Value, json};
use tickbrew_client_core::{
    AccountFeed, AccountLink, AccountStore, AccountStream, Client, ClientError, HttpReply,
    MessageStream, QuoteFeed, QuoteStore, StreamStatus, Target, Transport, Waits, WatchEvent,
    types::{
        Balance, ExternalOrder, InstrumentEntry, Link, Order, OrderCustody, OrderOutcome, Position,
        Quote,
    },
};

const ACCOUNT: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const RENAMED: &str = "adapter:/sim/TickBrew/sim/SIM-009";
const INSTRUMENT: &str = "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN";
const QUOTES: &str = "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN/quotes";

const SHORT: Waits = Waits {
    first: Duration::from_millis(5),
    longest: Duration::from_millis(40),
};

fn order_json(command_id: &str, state: &str) -> Value {
    json!({
        "command_id": command_id,
        "path": ACCOUNT,
        "symbol": "SYN",
        "side": "buy",
        "order_type": "limit",
        "quantity": "10",
        "price": "99.75",
        "trigger_price": null,
        "state": state,
        "client_order_id": "O-20261209-000001",
        "venue_order_id": "SIM1-0-1",
        "filled_quantity": "0",
        "avg_px": null,
        "fills": [],
        "reason": null,
        "unknown_reason": null,
        "late": false,
        "stop_in_market": "reject",
        "reduce_only": false,
        "closes_position": null,
        "converted_from": null,
        "converted_to": null,
        "custody": "venue",
        "commands": [],
        "history": [{"state": "forwarded", "ts_gateway": 1765000000000000000u64}]
    })
}

fn external_order_json(order_id: &str, state: &str) -> Value {
    json!({
        "path": ACCOUNT,
        "symbol": "SYN",
        "order_id": order_id,
        "venue_order_id": "V-1",
        "owner": "external",
        "side": "buy",
        "order_type": "limit",
        "quantity": "5",
        "filled_qty": "0",
        "price": "99.50",
        "trigger_price": null,
        "state": state,
        "reduce_only": false,
        "cancel": null,
        "ts_event": 1765000000100000000u64
    })
}

fn real_position_json(position_id: &str, ts_opened: u64, state: &str, qty: &str) -> Value {
    json!({
        "position_id": position_id,
        "path": ACCOUNT,
        "symbol": "SYN",
        "state": state,
        "side": if state == "closed" { "flat" } else { "long" },
        "quantity": qty,
        "avg_px_open": "99.75",
        "venue_avg_px_open": "99.75",
        "owner": "tickbrew",
        "avg_px_close": if state == "closed" { json!("100.25") } else { Value::Null },
        "realized_pnl": "0.00",
        "currency": "USD",
        "ts_opened": ts_opened,
        "ts_closed": if state == "closed" { json!(ts_opened + 1000) } else { Value::Null },
        "ts_event": ts_opened + 100
    })
}

fn virtual_position_json(position_id: &str, ts_opened: u64, state: &str, qty: &str) -> Value {
    json!({
        "virtual": true,
        "position_id": position_id,
        "path": ACCOUNT,
        "symbol": "SYN",
        "state": state,
        "side": if state == "closed" || state == "mixed" { "flat" } else { "long" },
        "quantity": qty,
        "avg_px_open": if state == "mixed" { Value::Null } else { json!("99.75") },
        "realized_pnl": "0.00",
        "unrealized_pnl": "0.45",
        "currency": "USD",
        "position_ids": ["P-1", "P-2"],
        "owners": {"P-1": "tickbrew", "P-2": "unknown"},
        "unknown": false,
        "ts_opened": ts_opened,
        "ts_closed": if state == "closed" { json!(ts_opened + 1000) } else { Value::Null },
        "ts_event": ts_opened + 100
    })
}

fn balance_json(amount: &str, ts_event: u64) -> Value {
    json!({
        "type": "balance",
        "path": ACCOUNT,
        "currency": "USD",
        "balance": amount,
        "ts_event": ts_event
    })
}

fn link_json(state: &str, connected: bool, ts_event: u64) -> Value {
    json!({
        "type": "link",
        "path": ACCOUNT,
        "state": state,
        "connected": connected,
        "ts_event": ts_event
    })
}

fn quote_json(bid: &str, ask: &str, ts_event: u64) -> Value {
    json!({
        "type": "quote",
        "path": INSTRUMENT,
        "bid": bid,
        "ask": ask,
        "bid_size": "5",
        "ask_size": "7",
        "ts_event": ts_event,
        "ts_init": ts_event + 50
    })
}

fn instruments_json() -> Value {
    json!({
        "instruments": [{
            "path": INSTRUMENT,
            "symbol": "SYN",
            "kind": "cfd",
            "description": "Synthetic CFD",
            "quote_currency": "USD",
            "price_precision": 2,
            "tick_size": "0.25",
            "size_increment": "1",
            "lot_size": "1",
            "attributes": {"asset_class": "CFD", "category": "Synthetic"}
        }]
    })
}

#[test]
fn types_decode_complete_api_bodies_and_tolerate_absent_null_and_unknown_words() {
    // Full order with commands, history, fills, netting, custody, closes_position, and unknown Gateway words.
    let order: Order = serde_json::from_str(
        r#"{
        "command_id": "cmd-1",
        "path": "adapter:/sim/TickBrew/sim/SIM-001",
        "symbol": "SYN",
        "side": null,
        "order_type": "future_order_type",
        "quantity": "3",
        "price": "99.75",
        "trigger_price": null,
        "state": "brand_new_state",
        "client_order_id": "O-1",
        "venue_order_id": "V-1",
        "filled_quantity": "2",
        "avg_px": "99.75",
        "fills": [{
            "price": "99.75",
            "quantity": "2",
            "trade_id": "T-1",
            "position_id": "P-1",
            "ts_event": 1765000000250000000
        }],
        "reason": null,
        "unknown_reason": null,
        "late": false,
        "stop_in_market": "custom_policy",
        "reduce_only": true,
        "closes_position": "virtual-SYN",
        "converted_from": null,
        "converted_to": null,
        "custody": "future_custody",
        "commands": [{
            "command_id": "mod-1",
            "op": "modify",
            "requested": {
                "quantity": "5",
                "price": "99.50",
                "trigger_price": null,
                "stop_in_market": "market"
            },
            "state": "applied",
            "reason": null,
            "unknown_reason": null,
            "late": false,
            "history": [
                {"state": "forwarded", "ts_gateway": 1765000001000000000},
                {"state": "applied", "ts_event": 1765000001020000000}
            ]
        }],
        "history": [
            {"state": "forwarded", "ts_gateway": 1765000000000000000},
            {"state": "submitted", "ts_event": 1765000000100000000}
        ],
        "netting": {
            "plan": {
                "command_id": "cmd-1",
                "account": "SIM-001",
                "symbol": "SYN",
                "virtual_id": "virtual-SYN",
                "origin": "submit",
                "side": "sell",
                "quantity": "3",
                "legs": [{
                    "client_order_id": "O-1",
                    "kind": "close",
                    "side": "sell",
                    "position_id": "P-1",
                    "quantity": "2",
                    "after_closes": false
                }],
                "cut": null,
                "ts_event": 1765000001000000000,
                "stopped": "leg_rejected"
            },
            "legs": [{
                "client_order_id": "O-1",
                "kind": "close",
                "side": "sell",
                "position_id": "P-1",
                "quantity": "2",
                "status": "filled",
                "filled_quantity": "2",
                "avg_px": "99.75",
                "reason": null
            }],
            "status": "incomplete"
        }
    }"#,
    )
    .unwrap();
    assert_eq!(order.side, None);
    assert_eq!(order.order_type, "future_order_type");
    assert_eq!(order.state, "brand_new_state");
    assert_eq!(order.stop_in_market.as_deref(), Some("custom_policy"));
    assert_eq!(order.closes_position.as_deref(), Some("virtual-SYN"));
    assert_eq!(order.custody, "future_custody");
    assert_eq!(order.commands.len(), 1);
    assert_eq!(
        order.commands[0]
            .requested
            .as_ref()
            .and_then(|r| r.price.as_deref()),
        Some("99.50")
    );
    let netting = order.netting.as_ref().unwrap();
    assert_eq!(netting.status, "incomplete");
    assert_eq!(
        netting.plan.as_ref().unwrap().stopped.as_deref(),
        Some("leg_rejected")
    );
    assert_eq!(netting.legs[0].filled_quantity.as_deref(), Some("2"));

    // Order with absent and explicit null fields.
    let sparse_order: Order = serde_json::from_value(json!({
        "command_id": "cmd-2",
        "path": ACCOUNT,
        "symbol": "SYN",
        "order_type": "market",
        "quantity": null,
        "state": "accepted",
        "fills": null,
        "commands": null,
        "history": null,
        "late": null,
        "reduce_only": null,
        "custody": null
    }))
    .unwrap();
    assert_eq!(sparse_order.custody, "venue");
    assert_eq!(sparse_order.custody_mark(), OrderCustody::Venue);
    assert!(sparse_order.fills.is_empty());
    assert!(sparse_order.commands.is_empty());
    assert!(sparse_order.history.is_empty());
    assert!(!sparse_order.late);
    assert!(!sparse_order.reduce_only);

    // External order with cancel and unknown words.
    let ext: ExternalOrder = serde_json::from_value(json!({
        "path": ACCOUNT,
        "symbol": "SYN",
        "order_id": "EXT-1",
        "venue_order_id": null,
        "owner": "future_owner",
        "side": "future_side",
        "order_type": "future_type",
        "quantity": "10",
        "filled_qty": "2",
        "price": "100.00",
        "trigger_price": null,
        "state": "future_state",
        "reduce_only": null,
        "cancel": {"command_id": "c-1", "state": "pending", "reason": null},
        "ts_event": 100
    }))
    .unwrap();
    assert_eq!(ext.owner, "future_owner");
    assert_eq!(ext.cancel.as_ref().unwrap().state, "pending");

    // Mixed virtual position with sides.
    let vpos: Position = serde_json::from_value(json!({
        "virtual": true,
        "position_id": "virtual-SYN",
        "path": ACCOUNT,
        "symbol": "SYN",
        "state": "mixed",
        "side": "flat",
        "quantity": "0",
        "avg_px_open": null,
        "realized_pnl": "0.00",
        "unrealized_pnl": "1.25",
        "currency": "USD",
        "position_ids": ["P-1", "P-2"],
        "owners": {"P-1": "tickbrew", "P-2": "future_owner"},
        "unknown": false,
        "sides": {
            "long": {"quantity": "2", "avg_px_open": "99.50", "unrealized_pnl": "1.00", "position_ids": ["P-1"]},
            "short": {"quantity": "2", "avg_px_open": "99.75", "unrealized_pnl": "0.25", "position_ids": ["P-2"]}
        },
        "ts_opened": 10,
        "ts_closed": null,
        "ts_event": 20
    }))
    .unwrap();
    assert!(vpos.is_virtual);
    assert_eq!(vpos.key(), ("virtual-SYN", 10));
    assert_eq!(vpos.sides.as_ref().unwrap().long.quantity, "2");
    assert_eq!(
        vpos.owners.get("P-2").map(String::as_str),
        Some("future_owner")
    );

    // Balance, Link, InstrumentEntry, Quote with optional fields absent/null.
    let bal: Balance = serde_json::from_value(balance_json("1000000.00", 5)).unwrap();
    assert_eq!(bal.balance, "1000000.00");
    let lnk: Link = serde_json::from_value(link_json("future_link_state", true, 6)).unwrap();
    assert_eq!(lnk.state, "future_link_state");
    let inst: InstrumentEntry = serde_json::from_value(json!({
        "path": INSTRUMENT,
        "symbol": "SYN",
        "kind": "cfd",
        "quote_currency": "USD",
        "price_precision": 2,
        "tick_size": "0.25",
        "size_increment": "1",
        "attributes": null
    }))
    .unwrap();
    assert!(inst.attributes.is_empty());
    let q: Quote = serde_json::from_value(json!({
        "path": INSTRUMENT,
        "bid": "100.00",
        "ask": "100.25",
        "ts_event": 7
    }))
    .unwrap();
    assert_eq!(
        (q.bid_size, q.ask_size, q.ts_init, q.conflated),
        (None, None, None, None)
    );
}

#[test]
fn order_custody_mark_covers_venue_local_local_inactive_absent_and_other() {
    let parse = |mut v: Value| -> Order { serde_json::from_value(v.take()).unwrap() };

    let mut absent = order_json("c1", "accepted");
    absent.as_object_mut().unwrap().remove("custody");
    let o = parse(absent);
    assert_eq!(o.custody_mark(), OrderCustody::Venue);
    assert_eq!(o.custody_mark().label(), None);

    for (raw, expected, label) in [
        ("venue", OrderCustody::Venue, None),
        ("local", OrderCustody::Local, Some("Local")),
        (
            "local_inactive",
            OrderCustody::LocalInactive,
            Some("Local inactive"),
        ),
        (
            "algo_engine",
            OrderCustody::Other("algo_engine".into()),
            Some("algo_engine"),
        ),
    ] {
        let mut body = order_json("c2", "emulated");
        body["custody"] = json!(raw);
        let order = parse(body);
        assert_eq!(order.custody_mark(), expected);
        assert_eq!(order.custody_mark().label(), label);
    }

    // Custody keeps its value alongside Unknown outcome.
    let mut local_unknown = order_json("c3", "unknown");
    local_unknown["custody"] = json!("local");
    let order = parse(local_unknown);
    assert_eq!(order.custody_mark(), OrderCustody::Local);
    assert_eq!(order.outcome_mark(), Some(OrderOutcome::Unknown));
}

#[test]
fn order_outcome_mark_follows_contract_table_and_unknown_wins_over_pending() {
    let parse = |body: Value| -> Order { serde_json::from_value(body).unwrap() };

    // Pending order states.
    for state in ["forwarded", "received", "pending_update", "pending_cancel"] {
        let order = parse(order_json("c1", state));
        assert_eq!(order.outcome_mark(), Some(OrderOutcome::Pending), "{state}");
        assert_eq!(OrderOutcome::Pending.label(), "Pending");
    }

    // Non-pending order states with no pending/unknown commands -> None.
    for state in [
        "submitted",
        "accepted",
        "triggered",
        "emulated",
        "released",
        "partially_filled",
        "filled",
        "canceled",
        "expired",
        "denied",
        "rejected",
        "refused",
        "working",
        "incomplete",
    ] {
        let mut body = order_json("c1", state);
        body["commands"] = json!([
            {"command_id": "m1", "op": "modify", "state": "applied"},
            {"command_id": "m2", "op": "cancel", "state": "rejected"},
            {"command_id": "m3", "op": "cancel", "state": "refused"},
            {"command_id": "m4", "op": "modify", "state": "converted"},
            {"command_id": "m5", "op": "cancel", "state": "superseded"}
        ]);
        assert_eq!(parse(body).outcome_mark(), None, "{state}");
    }

    // Pending command states on a non-pending order (including Local + Pending together).
    for cmd_state in ["forwarded", "received", "pending"] {
        let mut body = order_json("c1", "emulated");
        body["custody"] = json!("local");
        body["commands"] = json!([{"command_id": "x1", "op": "cancel", "state": cmd_state}]);
        let order = parse(body);
        assert_eq!(order.custody_mark(), OrderCustody::Local);
        assert_eq!(
            order.outcome_mark(),
            Some(OrderOutcome::Pending),
            "{cmd_state}"
        );
    }

    // Unknown order state.
    let order = parse(order_json("c1", "unknown"));
    assert_eq!(order.outcome_mark(), Some(OrderOutcome::Unknown));
    assert_eq!(OrderOutcome::Unknown.label(), "Unknown");

    // Unknown command state on an accepted order.
    let mut body = order_json("c1", "accepted");
    body["commands"] = json!([{"command_id": "x1", "op": "cancel", "state": "unknown"}]);
    assert_eq!(parse(body).outcome_mark(), Some(OrderOutcome::Unknown));

    // Unknown wins over Pending in every combination.
    let mut pending_order_unknown_cmd = order_json("c1", "pending_cancel");
    pending_order_unknown_cmd["commands"] =
        json!([{"command_id": "x1", "op": "modify", "state": "unknown"}]);
    assert_eq!(
        parse(pending_order_unknown_cmd).outcome_mark(),
        Some(OrderOutcome::Unknown)
    );

    let mut unknown_order_pending_cmd = order_json("c1", "unknown");
    unknown_order_pending_cmd["commands"] =
        json!([{"command_id": "x1", "op": "cancel", "state": "forwarded"}]);
    assert_eq!(
        parse(unknown_order_pending_cmd).outcome_mark(),
        Some(OrderOutcome::Unknown)
    );

    let mut mixed_cmds = order_json("c1", "accepted");
    mixed_cmds["commands"] = json!([
        {"command_id": "x1", "op": "modify", "state": "pending"},
        {"command_id": "x2", "op": "cancel", "state": "unknown"}
    ]);
    assert_eq!(
        parse(mixed_cmds).outcome_mark(),
        Some(OrderOutcome::Unknown)
    );
}

#[test]
fn orders_snapshot_replaces_records_and_updates_preserve_order_keyed_by_command_id() {
    let mut store = AccountStore::new(ACCOUNT);
    assert_eq!(store.view().orders.status, StreamStatus::Loading);

    // Snapshot sets records in Gateway order and makes stream Current.
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "orders": [order_json("c1", "accepted"), order_json("c2", "submitted")]
        })),
    );
    let v = store.view();
    assert_eq!(v.orders.status, StreamStatus::Current);
    let ids: Vec<&str> = v
        .orders
        .items
        .iter()
        .map(|o| o.command_id.as_str())
        .collect();
    assert_eq!(ids, ["c1", "c2"]);

    // Update replaces existing record in place without changing order.
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "order_update",
            "order": order_json("c1", "filled")
        })),
    );
    // New record goes last.
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "order_update",
            "order": order_json("c3", "forwarded")
        })),
    );
    let v = store.view();
    let pairs: Vec<(&str, &str)> = v
        .orders
        .items
        .iter()
        .map(|o| (o.command_id.as_str(), o.state.as_str()))
        .collect();
    assert_eq!(
        pairs,
        [("c1", "filled"), ("c2", "submitted"), ("c3", "forwarded")]
    );

    // A new snapshot replaces everything.
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "orders": [order_json("c9", "accepted")]
        })),
    );
    let v = store.view();
    assert_eq!(v.orders.items.len(), 1);
    assert_eq!(v.orders.items[0].command_id, "c9");
}

#[test]
fn external_orders_keyed_by_order_id_drop_ended_and_ignore_late_updates() {
    let mut store = AccountStore::new(ACCOUNT);
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "external_orders": [
                external_order_json("e1", "working"),
                external_order_json("e2", "working"),
                external_order_json("e3", "working"),
                external_order_json("e4", "working"),
                external_order_json("e5", "working")
            ]
        })),
    );
    assert_eq!(store.view().external_orders.status, StreamStatus::Current);
    assert_eq!(store.view().external_orders.items.len(), 5);

    // Update in place keeps order.
    let mut updated = external_order_json("e2", "working");
    updated["filled_qty"] = json!("2");
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({
            "type": "external_order_update",
            "external_order": updated
        })),
    );
    assert_eq!(store.view().external_orders.items[1].order_id, "e2");
    assert_eq!(store.view().external_orders.items[1].filled_qty, "2");

    // Each ended state leaves the list.
    for (id, end_state) in [
        ("e1", "canceled"),
        ("e2", "filled"),
        ("e3", "expired"),
        ("e4", "rejected"),
    ] {
        store.apply(
            AccountStream::ExternalOrders,
            WatchEvent::Message(json!({
                "type": "external_order_update",
                "external_order": external_order_json(id, end_state)
            })),
        );
    }
    let v = store.view();
    let remaining: Vec<&str> = v
        .external_orders
        .items
        .iter()
        .map(|o| o.order_id.as_str())
        .collect();
    assert_eq!(remaining, ["e5"]);

    // Late updates of ended orders (filled after canceled, working after expired, etc.) never bring them back.
    for (id, late_state) in [
        ("e1", "filled"),
        ("e1", "working"),
        ("e3", "filled"),
        ("e4", "unknown"),
    ] {
        let changed = store.apply(
            AccountStream::ExternalOrders,
            WatchEvent::Message(json!({
                "type": "external_order_update",
                "external_order": external_order_json(id, late_state)
            })),
        );
        assert!(!changed, "late update for {id} ({late_state}) is ignored");
    }
    let v = store.view();
    let remaining: Vec<&str> = v
        .external_orders
        .items
        .iter()
        .map(|o| o.order_id.as_str())
        .collect();
    assert_eq!(remaining, ["e5"]);

    // A new working external order goes last.
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({
            "type": "external_order_update",
            "external_order": external_order_json("e6", "working")
        })),
    );
    let v = store.view();
    let ids: Vec<&str> = v
        .external_orders
        .items
        .iter()
        .map(|o| o.order_id.as_str())
        .collect();
    assert_eq!(ids, ["e5", "e6"]);
}

#[test]
fn positions_keyed_by_position_id_and_ts_opened_and_virtual_cycle_replacement() {
    let mut store = AccountStore::new(ACCOUNT);

    // Real positions: same position_id with two ts_opened cycles stay distinct.
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "positions": [real_position_json("P-1", 100, "open", "4")]
        })),
    );
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "position_update",
            "position": real_position_json("P-1", 100, "closed", "0")
        })),
    );
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "position_update",
            "position": real_position_json("P-1", 200, "open", "2")
        })),
    );
    let v = store.view();
    let real_cycles: Vec<(&str, u64, &str)> = v
        .positions
        .items
        .iter()
        .map(|p| (p.position_id.as_str(), p.ts_opened, p.state.as_str()))
        .collect();
    assert_eq!(real_cycles, [("P-1", 100, "closed"), ("P-1", 200, "open")]);

    // Virtual positions: open cycle replaces another unclosed cycle of the same id,
    // while keeping closed cycles of that id.
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "positions": [
                virtual_position_json("virtual-SYN", 100, "closed", "0"),
                virtual_position_json("virtual-SYN", 200, "open", "4"),
                virtual_position_json("virtual-BTC", 250, "open", "1")
            ]
        })),
    );
    // A new open cycle of virtual-SYN replaces the unclosed 200 cycle, keeping closed 100 and virtual-BTC.
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "position_update",
            "position": virtual_position_json("virtual-SYN", 300, "open", "6")
        })),
    );
    let v = store.view();
    let cycles: Vec<(&str, u64, &str)> = v
        .positions
        .items
        .iter()
        .map(|p| (p.position_id.as_str(), p.ts_opened, p.state.as_str()))
        .collect();
    assert_eq!(
        cycles,
        [
            ("virtual-SYN", 100, "closed"),
            ("virtual-BTC", 250, "open"),
            ("virtual-SYN", 300, "open")
        ]
    );

    // A closed virtual cycle also removes older unclosed ones of its id.
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "position_update",
            "position": virtual_position_json("virtual-SYN", 400, "closed", "0")
        })),
    );
    let v = store.view();
    let cycles: Vec<(&str, u64, &str)> = v
        .positions
        .items
        .iter()
        .map(|p| (p.position_id.as_str(), p.ts_opened, p.state.as_str()))
        .collect();
    assert_eq!(
        cycles,
        [
            ("virtual-SYN", 100, "closed"),
            ("virtual-BTC", 250, "open"),
            ("virtual-SYN", 400, "closed")
        ]
    );
}

#[test]
fn balance_link_and_quotes_become_current_on_first_message() {
    let mut store = AccountStore::new(ACCOUNT);
    assert_eq!(store.view().balance.status, StreamStatus::Loading);
    assert_eq!(store.view().link.status, StreamStatus::Loading);

    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(balance_json("1000000.00", 1)),
    );
    assert_eq!(store.view().balance.status, StreamStatus::Current);
    assert_eq!(
        store.view().balance.value.as_ref().unwrap().balance,
        "1000000.00"
    );

    store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("current", true, 2)),
    );
    assert_eq!(store.view().link.status, StreamStatus::Current);
    assert!(matches!(
        store.view().account_link(),
        AccountLink::Current(l) if l.state == "current" && l.connected
    ));

    let mut qstore = QuoteStore::new(QUOTES);
    assert_eq!(qstore.view().status, StreamStatus::Loading);
    qstore.apply(WatchEvent::Message(quote_json("100.00", "100.25", 10)));
    let qv = qstore.view();
    assert_eq!(qv.status, StreamStatus::Current);
    assert_eq!(qv.quote.as_ref().unwrap().bid, "100.00");
    assert_eq!(qv.total, 1);
}

#[test]
fn quotes_count_every_tick_and_two_readers_do_not_steal_counts() {
    let mut qstore = QuoteStore::new(QUOTES);
    let mut reader_a = 0u64;
    let mut reader_b = 0u64;

    for i in 0..3 {
        qstore.apply(WatchEvent::Message(quote_json("100.00", "100.25", i)));
    }
    let v = qstore.view();
    assert_eq!(v.total, 3);
    assert_eq!(v.folded(&mut reader_a), 3);
    assert_eq!(v.folded(&mut reader_b), 3);

    // Conflated tick carries its own count.
    let mut conflated = quote_json("100.50", "100.75", 10);
    conflated["conflated"] = json!(4);
    qstore.apply(WatchEvent::Message(conflated));
    qstore.apply(WatchEvent::Message(quote_json("100.75", "101.00", 11)));

    // Reader A reads now; reader B skips a frame.
    let v1 = qstore.view();
    assert_eq!(v1.total, 8);
    assert_eq!(v1.folded(&mut reader_a), 5);

    qstore.apply(WatchEvent::Message(quote_json("101.00", "101.25", 12)));
    let v2 = qstore.view();
    assert_eq!(v2.total, 9);
    assert_eq!(v2.folded(&mut reader_a), 1);
    assert_eq!(v2.folded(&mut reader_b), 6);
}

#[test]
fn resyncing_and_not_available_keep_records_marked_and_open_alone_is_not_current() {
    let mut store = AccountStore::new(ACCOUNT);
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]})),
    );
    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(balance_json("500.00", 1)),
    );
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("current", true, 1)),
    );

    // Resyncing keeps records and marks LinkLost.
    for stream in [
        AccountStream::Orders,
        AccountStream::Balance,
        AccountStream::Link,
    ] {
        store.apply(
            stream,
            WatchEvent::Resyncing {
                cause: ClientError::Lagged,
                wait: SHORT.first,
            },
        );
    }
    // Open alone does NOT make any stream Current.
    for stream in [
        AccountStream::Orders,
        AccountStream::Balance,
        AccountStream::Link,
    ] {
        store.apply(stream, WatchEvent::Open);
    }
    let v = store.view();
    assert_eq!(
        v.orders.status,
        StreamStatus::LinkLost {
            cause: ClientError::Lagged
        }
    );
    assert_eq!(v.orders.items.len(), 1);
    assert_eq!(
        v.balance.status,
        StreamStatus::LinkLost {
            cause: ClientError::Lagged
        }
    );
    assert_eq!(v.balance.value.as_ref().unwrap().balance, "500.00");
    assert!(v.account_link().is_stale());

    // An order_update without a snapshot does NOT make orders Current.
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "order_update", "order": order_json("c1", "filled")})),
    );
    assert!(matches!(
        store.view().orders.status,
        StreamStatus::LinkLost { .. }
    ));

    // NotAvailable keeps records marked too.
    let na = ClientError::NotFound(Default::default());
    store.apply(
        AccountStream::Orders,
        WatchEvent::NotAvailable {
            cause: na.clone(),
            wait: SHORT.longest,
        },
    );
    store.apply(AccountStream::Orders, WatchEvent::Open);
    assert_eq!(
        store.view().orders.status,
        StreamStatus::NotAvailable { cause: na }
    );
    assert_eq!(store.view().orders.items.len(), 1);

    // Snapshot restores orders to Current; message restores balance and link to Current.
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": [order_json("c1", "filled")]})),
    );
    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(balance_json("400.00", 2)),
    );
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("current", true, 2)),
    );
    assert_eq!(store.view().orders.status, StreamStatus::Current);
    assert_eq!(store.view().balance.status, StreamStatus::Current);
    assert_eq!(store.view().link.status, StreamStatus::Current);

    // Same rule for quotes.
    let mut qstore = QuoteStore::new(QUOTES);
    qstore.apply(WatchEvent::Message(quote_json("100.00", "100.25", 1)));
    qstore.apply(WatchEvent::Resyncing {
        cause: ClientError::ServerClosed,
        wait: SHORT.first,
    });
    qstore.apply(WatchEvent::Open);
    assert_eq!(
        qstore.view().status,
        StreamStatus::LinkLost {
            cause: ClientError::ServerClosed
        }
    );
    assert_eq!(qstore.view().quote.as_ref().unwrap().bid, "100.00");
    qstore.apply(WatchEvent::Message(quote_json("100.25", "100.50", 2)));
    assert_eq!(qstore.view().status, StreamStatus::Current);
}

#[test]
fn forbidden_and_removed_drop_data_while_failed_keeps_it_marked() {
    // Forbidden drops data across every stream.
    let mut store = AccountStore::new(ACCOUNT);
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]})),
    );
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(
            json!({"type": "snapshot", "external_orders": [external_order_json("e1", "working")]}),
        ),
    );
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(
            json!({"type": "snapshot", "positions": [real_position_json("P-1", 1, "open", "1")]}),
        ),
    );
    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(balance_json("100.00", 1)),
    );
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("current", true, 1)),
    );

    for stream in [
        AccountStream::Orders,
        AccountStream::ExternalOrders,
        AccountStream::Positions,
        AccountStream::Balance,
        AccountStream::Link,
    ] {
        store.apply(stream, WatchEvent::Forbidden);
    }
    let v = store.view();
    assert_eq!(v.orders.status, StreamStatus::Forbidden);
    assert!(v.orders.items.is_empty());
    assert_eq!(v.external_orders.status, StreamStatus::Forbidden);
    assert!(v.external_orders.items.is_empty());
    assert_eq!(v.positions.status, StreamStatus::Forbidden);
    assert!(v.positions.items.is_empty());
    assert_eq!(v.balance.status, StreamStatus::Forbidden);
    assert!(v.balance.value.is_none());
    assert_eq!(v.link.status, StreamStatus::Forbidden);
    assert!(v.link.value.is_none());

    // Removed drops data too.
    let mut qstore = QuoteStore::new(QUOTES);
    qstore.apply(WatchEvent::Message(quote_json("100.00", "100.25", 1)));
    qstore.apply(WatchEvent::Removed);
    assert_eq!(qstore.view().status, StreamStatus::Removed);
    assert!(qstore.view().quote.is_none());

    // Failed keeps data marked.
    let mut store = AccountStore::new(ACCOUNT);
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]})),
    );
    store.apply(
        AccountStream::Orders,
        WatchEvent::Failed(ClientError::Unauthenticated(Default::default())),
    );
    let v = store.view();
    assert_eq!(
        v.orders.status,
        StreamStatus::Failed {
            cause: ClientError::Unauthenticated(Default::default())
        }
    );
    assert_eq!(v.orders.items.len(), 1);
}

#[test]
fn renamed_moves_path_and_keeps_records_marked_until_new_snapshot_or_message() {
    let mut store = AccountStore::new(ACCOUNT);
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]})),
    );
    let new_orders = format!("{RENAMED}/orders");
    store.apply(
        AccountStream::Orders,
        WatchEvent::Renamed {
            from: format!("{ACCOUNT}/orders"),
            to: new_orders.clone(),
        },
    );
    let v = store.view();
    assert_eq!(v.account, RENAMED);
    assert_eq!(v.orders.path, new_orders);
    assert!(matches!(
        v.orders.status,
        StreamStatus::LinkLost {
            cause: ClientError::Renamed { path: Some(ref p) }
        } if p == &new_orders
    ));
    assert_eq!(v.orders.items.len(), 1);

    // Open alone keeps them marked; new snapshot makes it Current.
    store.apply(AccountStream::Orders, WatchEvent::Open);
    assert!(matches!(
        store.view().orders.status,
        StreamStatus::LinkLost { .. }
    ));
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
    );
    assert_eq!(store.view().orders.status, StreamStatus::Current);
    assert!(store.view().orders.items.is_empty());

    // Quotes rename moves path and marks stale until next quote.
    let mut qstore = QuoteStore::new(QUOTES);
    qstore.apply(WatchEvent::Message(quote_json("100.00", "100.25", 1)));
    let new_quotes = format!("{RENAMED}/instruments/cfd/SYN/quotes");
    qstore.apply(WatchEvent::Renamed {
        from: QUOTES.into(),
        to: new_quotes.clone(),
    });
    assert_eq!(qstore.view().path, new_quotes);
    assert!(matches!(
        qstore.view().status,
        StreamStatus::LinkLost { .. }
    ));
    assert_eq!(qstore.view().quote.as_ref().unwrap().bid, "100.00");
}

#[test]
fn unreadable_message_marks_failed_and_keeps_last_good_records() {
    let mut store = AccountStore::new(ACCOUNT);
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]})),
    );
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "order_update", "order": {"broken": true}})),
    );
    let v = store.view();
    assert!(matches!(
        v.orders.status,
        StreamStatus::Failed {
            cause: ClientError::Decode(_)
        }
    ));
    assert_eq!(v.orders.items.len(), 1);
    assert_eq!(v.orders.items[0].command_id, "c1");

    // Unexpected type on balance keeps last good balance.
    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(balance_json("100.00", 1)),
    );
    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(json!({"type": "not_balance"})),
    );
    assert!(matches!(
        store.view().balance.status,
        StreamStatus::Failed {
            cause: ClientError::Decode(_)
        }
    ));
    assert_eq!(
        store.view().balance.value.as_ref().unwrap().balance,
        "100.00"
    );

    // Malformed quote keeps last good quote and total.
    let mut qstore = QuoteStore::new(QUOTES);
    qstore.apply(WatchEvent::Message(quote_json("100.00", "100.25", 1)));
    qstore.apply(WatchEvent::Message(
        json!({"type": "quote", "bid": "100.00"}),
    ));
    assert!(matches!(
        qstore.view().status,
        StreamStatus::Failed {
            cause: ClientError::Decode(_)
        }
    ));
    assert_eq!(qstore.view().quote.as_ref().unwrap().bid, "100.00");
    assert_eq!(qstore.view().total, 1);
}

#[test]
fn simulated_account_link_says_no_link_reported_and_recovers_after_reconnect() {
    let mut store = AccountStore::new(ACCOUNT);
    let v = store.view();
    assert_eq!(v.account_link(), AccountLink::NoneReported);
    assert_eq!(v.account_link().label(), "no link reported");
    assert!(!v.account_link().is_fault());
    assert!(!v.account_link().is_stale());

    // When the Gateway connection drops, link is LinkLost (a fault).
    store.apply(
        AccountStream::Link,
        WatchEvent::Resyncing {
            cause: ClientError::ServerClosed,
            wait: SHORT.first,
        },
    );
    assert!(store.view().account_link().is_fault());
    assert!(matches!(
        store.view().link.status,
        StreamStatus::LinkLost { .. }
    ));

    // When the watch reopens with still no link ever reported, it returns to "no link reported" (not Current, not stuck LinkLost).
    store.apply(AccountStream::Link, WatchEvent::Open);
    assert_eq!(store.view().account_link(), AccountLink::NoneReported);
    assert_eq!(store.view().link.status, StreamStatus::Loading);
}

// Feed tests with an in-memory scripted transport.

enum WsBehavior {
    Items(Vec<Result<Option<String>, ClientError>>),
}

struct MockTransport {
    gets: Mutex<HashMap<String, VecDeque<Result<HttpReply, ClientError>>>>,
    opens: Mutex<HashMap<String, VecDeque<Result<WsBehavior, ClientError>>>>,
    get_paths: Mutex<Vec<String>>,
}

impl MockTransport {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            gets: Mutex::default(),
            opens: Mutex::default(),
            get_paths: Mutex::default(),
        })
    }

    fn push_get(&self, path: &str, reply: Result<HttpReply, ClientError>) {
        self.gets
            .lock()
            .unwrap()
            .entry(path.to_owned())
            .or_default()
            .push_back(reply);
    }

    fn push_ws(&self, path: &str, items: Vec<Result<Option<String>, ClientError>>) {
        self.opens
            .lock()
            .unwrap()
            .entry(path.to_owned())
            .or_default()
            .push_back(Ok(WsBehavior::Items(items)));
    }
}

struct MockStream {
    items: VecDeque<Result<Option<String>, ClientError>>,
}

impl MessageStream for MockStream {
    async fn next_text(&mut self) -> Result<Option<String>, ClientError> {
        match self.items.pop_front() {
            Some(item) => item,
            None => std::future::pending().await,
        }
    }
}

struct SharedMock(Arc<MockTransport>);

impl Transport for SharedMock {
    type Stream = MockStream;

    async fn get(&self, target: &Target<'_>) -> Result<HttpReply, ClientError> {
        self.0
            .get_paths
            .lock()
            .unwrap()
            .push(target.path.to_owned());
        let next = self
            .0
            .gets
            .lock()
            .unwrap()
            .get_mut(target.path)
            .and_then(VecDeque::pop_front);
        match next {
            Some(r) => r,
            None => Err(ClientError::NotFound(Default::default())),
        }
    }

    async fn open(&self, target: &Target<'_>) -> Result<MockStream, ClientError> {
        let next = self
            .0
            .opens
            .lock()
            .unwrap()
            .get_mut(target.path)
            .and_then(VecDeque::pop_front);
        match next {
            Some(Ok(WsBehavior::Items(items))) => Ok(MockStream {
                items: items.into(),
            }),
            Some(Err(e)) => Err(e),
            None => Ok(MockStream {
                items: VecDeque::new(),
            }),
        }
    }
}

fn ok_reply(body: Value) -> Result<HttpReply, ClientError> {
    Ok(HttpReply {
        status: 200,
        body: body.to_string().into_bytes(),
    })
}

fn err_reply(status: u16, code: &str) -> Result<HttpReply, ClientError> {
    Ok(HttpReply {
        status,
        body: json!({"error": {"code": code, "message": "m"}})
            .to_string()
            .into_bytes(),
    })
}

async fn wait_for(notify: &tokio::sync::Notify, mut check: impl FnMut() -> bool) {
    within(async {
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if check() {
                return;
            }
            notified.await;
        }
    })
    .await;
}

#[tokio::test]
async fn account_feed_reads_instruments_at_start_retries_failures_and_reloads_on_reconnect_and_rename()
 {
    let mock = MockTransport::new();
    let inst_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/instruments";
    let renamed_inst_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-009/instruments";
    let orders_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";
    let renamed_orders_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-009/orders";

    // Part 1: startup retries (503 -> LinkLost, 404 -> NotAvailable, 200 -> Current).
    mock.push_get(inst_path, err_reply(503, "engine_unavailable"));
    mock.push_get(inst_path, err_reply(404, "not_found"));
    mock.push_get(inst_path, ok_reply(instruments_json()));
    mock.push_ws(
        orders_path,
        vec![Ok(Some(
            json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]}).to_string(),
        ))],
    );

    let client = Arc::new(
        Client::with_transport("http://127.0.0.1:1", "t", SharedMock(mock.clone())).unwrap(),
    );
    let notify = Arc::new(tokio::sync::Notify::new());
    let n = notify.clone();
    let feed = AccountFeed::start(client, ACCOUNT, SHORT, move || n.notify_waiters());

    wait_for(&notify, || {
        let v = feed.view();
        v.instruments.status == StreamStatus::Current && v.orders.status == StreamStatus::Current
    })
    .await;
    assert_eq!(feed.view().instruments.items[0].symbol, "SYN");
    assert_eq!(mock.get_paths.lock().unwrap().len(), 3);
    drop(feed);

    // Part 2: reconnect and rename both reload instruments.
    let mock = MockTransport::new();
    mock.push_get(inst_path, ok_reply(instruments_json()));
    let mut inst_reconnected = instruments_json();
    inst_reconnected["instruments"][0]["description"] = json!("Reconnected");
    mock.push_get(inst_path, ok_reply(inst_reconnected));
    let mut inst_renamed = instruments_json();
    inst_renamed["instruments"][0]["description"] = json!("Renamed");
    mock.push_get(renamed_inst_path, ok_reply(inst_renamed.clone()));
    mock.push_get(renamed_inst_path, ok_reply(inst_renamed));

    mock.push_ws(
        orders_path,
        vec![
            Ok(Some(
                json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]}).to_string(),
            )),
            Err(ClientError::Lagged),
        ],
    );
    mock.push_ws(
        orders_path,
        vec![
            Ok(Some(
                json!({"type": "snapshot", "orders": [order_json("c1", "filled")]}).to_string(),
            )),
            Ok(Some(
                json!({"type": "closed", "reason": "renamed", "path": RENAMED}).to_string(),
            )),
            Err(ClientError::Renamed { path: None }),
        ],
    );
    mock.push_ws(
        renamed_orders_path,
        vec![Ok(Some(
            json!({"type": "snapshot", "orders": [order_json("c2", "accepted")]}).to_string(),
        ))],
    );

    let client = Arc::new(
        Client::with_transport("http://127.0.0.1:1", "t", SharedMock(mock.clone())).unwrap(),
    );
    let notify = Arc::new(tokio::sync::Notify::new());
    let n = notify.clone();
    let feed = AccountFeed::start(client, ACCOUNT, SHORT, move || n.notify_waiters());

    wait_for(&notify, || {
        let v = feed.view();
        v.account == RENAMED
            && v.orders.status == StreamStatus::Current
            && v.instruments.status == StreamStatus::Current
            && v.instruments
                .items
                .first()
                .and_then(|i| i.description.as_deref())
                == Some("Renamed")
    })
    .await;

    let v = feed.view();
    assert_eq!(v.orders.items[0].command_id, "c2");
    assert_eq!(v.instruments.path, format!("{RENAMED}/instruments"));
    let gets = mock.get_paths.lock().unwrap().clone();
    assert!(gets.iter().any(|p| p == inst_path), "{gets:?}");
    assert!(gets.iter().any(|p| p == renamed_inst_path), "{gets:?}");
}

#[tokio::test]
async fn account_feed_calls_on_change_outside_lock_and_view_shares_arc_records() {
    let mock = MockTransport::new();
    let inst_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/instruments";
    let orders_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";
    mock.push_get(inst_path, ok_reply(instruments_json()));
    mock.push_ws(
        orders_path,
        vec![Ok(Some(
            json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]}).to_string(),
        ))],
    );

    let client =
        Arc::new(Client::with_transport("http://127.0.0.1:1", "t", SharedMock(mock)).unwrap());
    let feed_slot: Arc<Mutex<Option<AccountFeed>>> = Arc::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let notify = Arc::new(tokio::sync::Notify::new());

    let slot_cb = feed_slot.clone();
    let calls_cb = calls.clone();
    let notify_cb = notify.clone();
    let feed = AccountFeed::start(client, ACCOUNT, SHORT, move || {
        // Calling view() synchronously inside on_change would deadlock if the lock were still held.
        if let Some(f) = slot_cb.lock().unwrap().as_ref() {
            let _ = f.view();
        }
        calls_cb.fetch_add(1, Ordering::SeqCst);
        notify_cb.notify_waiters();
    });
    *feed_slot.lock().unwrap() = Some(feed);

    wait_for(&notify, || {
        let guard = feed_slot.lock().unwrap();
        let v = guard.as_ref().unwrap().view();
        v.orders.status == StreamStatus::Current && v.instruments.status == StreamStatus::Current
    })
    .await;

    let guard = feed_slot.lock().unwrap();
    let f = guard.as_ref().unwrap();
    let v1 = f.view();
    let v2 = f.view();
    assert!(Arc::ptr_eq(&v1.orders.items, &v2.orders.items));
    assert!(Arc::ptr_eq(&v1.orders.items[0], &v2.orders.items[0]));
    assert!(Arc::ptr_eq(&v1.instruments.items, &v2.instruments.items));
    assert!(calls.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn quote_feed_applies_quotes_in_order_and_drop_closes_sockets_and_releases_callback() {
    let steps: Vec<Step> = (0..10)
        .map(|i| {
            text(quote_json(
                &format!("100.{i:02}"),
                &format!("101.{i:02}"),
                i,
            ))
        })
        .collect();
    let mut server = serve(vec![ws(steps)]).await;
    let client = Arc::new(Client::new(&server.url, "t").unwrap());

    let token = Arc::new(());
    let weak = Arc::downgrade(&token);
    let notify = Arc::new(tokio::sync::Notify::new());
    let n = notify.clone();
    let feed = QuoteFeed::start(client, INSTRUMENT, SHORT, move || {
        let _keep = &token;
        n.notify_waiters();
    });

    wait_for(&notify, || feed.view().total == 10).await;

    let v = feed.view();
    assert_eq!(v.status, StreamStatus::Current);
    assert_eq!(v.quote.as_ref().unwrap().bid, "100.09");
    assert_eq!(v.total, 10);

    // Drop ends the task, closes the socket on the server, and releases the callback.
    drop(feed);
    server.request().await;
    assert_eq!(server.next().await, Seen::Gone);
    within(async {
        while weak.upgrade().is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

#[tokio::test]
async fn account_feed_drop_closes_all_sockets_and_releases_callback() {
    let mut server = serve(vec![
        ws(vec![]),
        ws(vec![]),
        ws(vec![]),
        ws(vec![]),
        ws(vec![]),
        ws(vec![]),
    ])
    .await;
    let client = Arc::new(Client::new(&server.url, "t").unwrap());

    let token = Arc::new(());
    let weak = Arc::downgrade(&token);
    let feed = AccountFeed::start(client, ACCOUNT, SHORT, move || {
        let _keep = &token;
    });

    // Wait for all 5 watch sockets to open on the server (instruments GET may arrive too).
    let mut ws_opened = 0usize;
    within(async {
        while ws_opened < 5 {
            if let Seen::Request(path, proto) = server.next().await
                && !proto.is_empty()
                && path.starts_with("/v1/ns/adapter/")
            {
                ws_opened += 1;
            }
        }
    })
    .await;

    drop(feed);

    // Every open watch socket closes on the server and the callback is released.
    let mut gone = 0usize;
    within(async {
        while gone < 5 {
            if server.next().await == Seen::Gone {
                gone += 1;
            }
        }
        while weak.upgrade().is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

enum GatedWsStep {
    Now(Result<Option<String>, ClientError>),
    Wait(tokio::sync::oneshot::Receiver<Result<Option<String>, ClientError>>),
}

struct GatedStream {
    steps: VecDeque<GatedWsStep>,
}

impl MessageStream for GatedStream {
    async fn next_text(&mut self) -> Result<Option<String>, ClientError> {
        match self.steps.pop_front() {
            Some(GatedWsStep::Now(item)) => item,
            Some(GatedWsStep::Wait(rx)) => rx.await.unwrap_or(Ok(None)),
            None => std::future::pending().await,
        }
    }
}

type GetReply = Result<HttpReply, ClientError>;
type OpenReply = Result<Vec<GatedWsStep>, ClientError>;

struct GatedTransport {
    gets: Mutex<VecDeque<tokio::sync::oneshot::Receiver<GetReply>>>,
    get_started: tokio::sync::mpsc::UnboundedSender<String>,
    opens: Mutex<HashMap<String, VecDeque<tokio::sync::oneshot::Receiver<OpenReply>>>>,
}

impl GatedTransport {
    fn new() -> (Arc<Self>, tokio::sync::mpsc::UnboundedReceiver<String>) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        (
            Arc::new(Self {
                gets: Mutex::default(),
                get_started: tx,
                opens: Mutex::default(),
            }),
            rx,
        )
    }

    fn push_get(&self) -> tokio::sync::oneshot::Sender<Result<HttpReply, ClientError>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.gets.lock().unwrap().push_back(rx);
        tx
    }

    fn push_open(
        &self,
        path: &str,
    ) -> tokio::sync::oneshot::Sender<Result<Vec<GatedWsStep>, ClientError>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.opens
            .lock()
            .unwrap()
            .entry(path.to_owned())
            .or_default()
            .push_back(rx);
        tx
    }

    fn push_open_now(&self, path: &str, result: Result<Vec<GatedWsStep>, ClientError>) {
        let tx = self.push_open(path);
        let _ = tx.send(result);
    }
}

struct SharedGated(Arc<GatedTransport>);

impl Transport for SharedGated {
    type Stream = GatedStream;

    async fn get(&self, target: &Target<'_>) -> Result<HttpReply, ClientError> {
        let _ = self.0.get_started.send(target.path.to_owned());
        let rx = self.0.gets.lock().unwrap().pop_front();
        match rx {
            Some(rx) => rx.await.unwrap_or(Err(ClientError::ServerClosed)),
            None => Err(ClientError::NotFound(Default::default())),
        }
    }

    async fn open(&self, target: &Target<'_>) -> Result<GatedStream, ClientError> {
        let rx = self
            .0
            .opens
            .lock()
            .unwrap()
            .get_mut(target.path)
            .and_then(VecDeque::pop_front);
        match rx {
            Some(rx) => match rx.await {
                Ok(Ok(steps)) => Ok(GatedStream {
                    steps: steps.into(),
                }),
                Ok(Err(err)) => Err(err),
                Err(_) => Err(ClientError::ServerClosed),
            },
            None => Ok(GatedStream {
                steps: VecDeque::new(),
            }),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn account_feed_refresh_during_failing_get_resets_backoff_and_retries_once_immediately() {
    let orders_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";
    let (mock, mut get_started) = GatedTransport::new();
    let waits = Waits {
        first: Duration::from_millis(250),
        longest: Duration::from_secs(10),
    };

    let g1 = mock.push_get();
    let g2 = mock.push_get();
    let g3 = mock.push_get();
    let g4 = mock.push_get();
    let g5 = mock.push_get();
    let g6 = mock.push_get();

    let (orders1_drop_tx, orders1_drop_rx) = tokio::sync::oneshot::channel();
    mock.push_open_now(orders_path, Ok(vec![GatedWsStep::Wait(orders1_drop_rx)]));
    mock.push_open_now(
        orders_path,
        Ok(vec![GatedWsStep::Now(Ok(Some(
            json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]}).to_string(),
        )))]),
    );

    let client = Arc::new(
        Client::with_transport("http://127.0.0.1:1", "t", SharedGated(mock.clone())).unwrap(),
    );
    let notify = Arc::new(tokio::sync::Notify::new());
    let n = notify.clone();
    let feed = AccountFeed::start(client, ACCOUNT, waits, move || n.notify_waiters());

    // Grow backoff: 250ms -> 500ms -> 1s -> next would be 2s.
    assert!(get_started.recv().await.is_some());
    let _ = g1.send(err_reply(503, "engine_unavailable"));
    assert!(get_started.recv().await.is_some());
    let _ = g2.send(err_reply(503, "engine_unavailable"));
    assert!(get_started.recv().await.is_some());
    let _ = g3.send(err_reply(503, "engine_unavailable"));
    assert!(get_started.recv().await.is_some());

    // While g4 is in flight, reconnect orders (Lagged -> Open -> Refresh).
    let _ = orders1_drop_tx.send(Err(ClientError::Lagged));
    wait_for(&notify, || {
        feed.view().orders.status == StreamStatus::Current
    })
    .await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    // g4 fails: remembered Refresh must trigger an immediate retry, not wait the grown 2s backoff.
    let t_fail = tokio::time::Instant::now();
    let _ = g4.send(err_reply(503, "engine_unavailable"));
    assert!(get_started.recv().await.is_some());
    assert!(
        t_fail.elapsed() < Duration::from_millis(50),
        "expected immediate retry after in-flight Refresh, waited {:?}",
        t_fail.elapsed()
    );

    // g5 fails too: immediate retry happens only once, and backoff was reset to waits.first (250ms).
    let t_second_fail = tokio::time::Instant::now();
    let _ = g5.send(err_reply(503, "engine_unavailable"));
    assert!(get_started.recv().await.is_some());
    let second_wait = t_second_fail.elapsed();
    assert!(
        second_wait >= Duration::from_millis(250) && second_wait < Duration::from_millis(500),
        "expected reset backoff of ~250ms after one-time immediate retry, waited {second_wait:?}"
    );

    let _ = g6.send(ok_reply(instruments_json()));
    wait_for(&notify, || {
        feed.view().instruments.status == StreamStatus::Current
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn account_feed_link_lost_during_get_marks_records_link_lost_until_refresh() {
    let orders_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";
    let (mock, mut get_started) = GatedTransport::new();
    let waits = Waits {
        first: Duration::from_millis(250),
        longest: Duration::from_secs(10),
    };

    let g1 = mock.push_get();
    let g2 = mock.push_get();

    let (orders1_drop_tx, orders1_drop_rx) = tokio::sync::oneshot::channel();
    mock.push_open_now(
        orders_path,
        Ok(vec![
            GatedWsStep::Now(Ok(Some(
                json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]}).to_string(),
            ))),
            GatedWsStep::Wait(orders1_drop_rx),
        ]),
    );
    let orders2_open_tx = mock.push_open(orders_path);

    let client = Arc::new(
        Client::with_transport("http://127.0.0.1:1", "t", SharedGated(mock.clone())).unwrap(),
    );
    let notify = Arc::new(tokio::sync::Notify::new());
    let n = notify.clone();
    let feed = AccountFeed::start(client, ACCOUNT, waits, move || n.notify_waiters());

    assert!(get_started.recv().await.is_some());
    wait_for(&notify, || {
        feed.view().orders.status == StreamStatus::Current
    })
    .await;

    // LinkLost arrives while g1 is in flight; orders WS #2 stays gated so no Refresh yet.
    let _ = orders1_drop_tx.send(Err(ClientError::ServerClosed));
    wait_for(&notify, || {
        matches!(feed.view().orders.status, StreamStatus::LinkLost { .. })
    })
    .await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    // g1 completes Ok: records must be applied and marked LinkLost, not Current.
    let _ = g1.send(ok_reply(instruments_json()));
    wait_for(&notify, || !feed.view().instruments.items.is_empty()).await;
    let v = feed.view();
    assert_eq!(v.instruments.items[0].symbol, "SYN");
    assert!(
        matches!(v.instruments.status, StreamStatus::LinkLost { .. }),
        "expected instruments marked LinkLost after in-flight LinkLost + Ok, got {:?}",
        v.instruments.status
    );

    // Next Refresh (orders reconnects) fetches instruments again and restores Current.
    let _ = orders2_open_tx.send(Ok(vec![GatedWsStep::Now(Ok(Some(
        json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]}).to_string(),
    )))]));
    assert!(get_started.recv().await.is_some());
    let mut refreshed = instruments_json();
    refreshed["instruments"][0]["description"] = json!("After refresh");
    let _ = g2.send(ok_reply(refreshed));
    wait_for(&notify, || {
        let v = feed.view();
        v.instruments.status == StreamStatus::Current
            && v.instruments
                .items
                .first()
                .and_then(|i| i.description.as_deref())
                == Some("After refresh")
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn account_feed_channel_close_during_get_still_applies_result() {
    let (mock, mut get_started) = GatedTransport::new();
    let g1 = mock.push_get();

    for suffix in ["orders", "external_orders", "positions", "balance", "link"] {
        let path = format!("/v1/ns/adapter/sim/TickBrew/sim/SIM-001/{suffix}");
        mock.push_open_now(&path, Err(ClientError::Unauthenticated(Default::default())));
    }

    let client = Arc::new(
        Client::with_transport("http://127.0.0.1:1", "t", SharedGated(mock.clone())).unwrap(),
    );
    let notify = Arc::new(tokio::sync::Notify::new());
    let n = notify.clone();
    let feed = AccountFeed::start(client, ACCOUNT, SHORT, move || n.notify_waiters());

    assert!(get_started.recv().await.is_some());
    // Wait until every watch task has failed and dropped its sender.
    wait_for(&notify, || {
        let v = feed.view();
        matches!(v.orders.status, StreamStatus::Failed { .. })
            && matches!(v.external_orders.status, StreamStatus::Failed { .. })
            && matches!(v.positions.status, StreamStatus::Failed { .. })
            && matches!(v.balance.status, StreamStatus::Failed { .. })
            && matches!(v.link.status, StreamStatus::Failed { .. })
    })
    .await;
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }

    // Complete GET after rx closed: result must still be applied.
    let _ = g1.send(ok_reply(instruments_json()));
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    let v = feed.view();
    assert_eq!(
        v.instruments.status,
        StreamStatus::Current,
        "instruments stayed {:?} when rx closed during GET",
        v.instruments.status
    );
    assert_eq!(v.instruments.items.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn account_feed_zero_first_wait_respects_shortest_wait_floor() {
    let (mock, mut get_started) = GatedTransport::new();
    let waits = Waits {
        first: Duration::ZERO,
        longest: Duration::from_secs(10),
    };
    let g1 = mock.push_get();
    let g2 = mock.push_get();
    let g3 = mock.push_get();

    let client = Arc::new(
        Client::with_transport("http://127.0.0.1:1", "t", SharedGated(mock.clone())).unwrap(),
    );
    let _feed = AccountFeed::start(client, ACCOUNT, waits, || {});

    assert!(get_started.recv().await.is_some());
    let t0 = tokio::time::Instant::now();
    let _ = g1.send(err_reply(503, "engine_unavailable"));
    assert!(get_started.recv().await.is_some());
    assert!(
        t0.elapsed() >= Duration::from_millis(1),
        "zero first wait spun without SHORTEST_WAIT floor: elapsed {:?}",
        t0.elapsed()
    );

    let t1 = tokio::time::Instant::now();
    let _ = g2.send(err_reply(503, "engine_unavailable"));
    assert!(get_started.recv().await.is_some());
    assert!(
        t1.elapsed() >= Duration::from_millis(2),
        "backoff did not double from SHORTEST_WAIT floor: elapsed {:?}",
        t1.elapsed()
    );
    let _ = g3.send(ok_reply(instruments_json()));
}

#[tokio::test(start_paused = true)]
async fn account_feed_refresh_during_succeeding_get_starts_one_more_get() {
    let orders_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";
    let (mock, mut get_started) = GatedTransport::new();
    let waits = Waits {
        first: Duration::from_millis(250),
        longest: Duration::from_secs(10),
    };

    let g1 = mock.push_get();
    let g2 = mock.push_get();

    let (orders1_drop_tx, orders1_drop_rx) = tokio::sync::oneshot::channel();
    mock.push_open_now(
        orders_path,
        Ok(vec![
            GatedWsStep::Now(Ok(Some(
                json!({"type": "snapshot", "orders": [order_json("c1", "accepted")]}).to_string(),
            ))),
            GatedWsStep::Wait(orders1_drop_rx),
        ]),
    );
    mock.push_open_now(
        orders_path,
        Ok(vec![GatedWsStep::Now(Ok(Some(
            json!({"type": "snapshot", "orders": [order_json("c1", "filled")]}).to_string(),
        )))]),
    );

    let client = Arc::new(
        Client::with_transport("http://127.0.0.1:1", "t", SharedGated(mock.clone())).unwrap(),
    );
    let notify = Arc::new(tokio::sync::Notify::new());
    let n = notify.clone();
    let feed = AccountFeed::start(client, ACCOUNT, waits, move || n.notify_waiters());

    // Initial GET (g1) is in flight while orders reconnects (Lagged -> Open -> Refresh).
    assert!(get_started.recv().await.is_some());
    wait_for(&notify, || {
        feed.view().orders.status == StreamStatus::Current
    })
    .await;

    let _ = orders1_drop_tx.send(Err(ClientError::Lagged));
    wait_for(&notify, || {
        feed.view()
            .orders
            .items
            .first()
            .is_some_and(|o| o.state == "filled")
    })
    .await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    // g1 succeeds: the in-flight Refresh must still start one more GET.
    let mut before = instruments_json();
    before["instruments"][0]["description"] = json!("Before refresh");
    let _ = g1.send(ok_reply(before));

    assert!(
        tokio::time::timeout(Duration::from_secs(1), get_started.recv())
            .await
            .is_ok_and(|p| p.is_some()),
        "expected one more instruments GET after Refresh arrived during a succeeding GET"
    );

    let mut after = instruments_json();
    after["instruments"][0]["description"] = json!("After refresh");
    let _ = g2.send(ok_reply(after));
    wait_for(&notify, || {
        let v = feed.view();
        v.instruments.status == StreamStatus::Current
            && v.instruments
                .items
                .first()
                .and_then(|i| i.description.as_deref())
                == Some("After refresh")
    })
    .await;

    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(
        get_started.try_recv().is_err(),
        "expected exactly one follow-up GET, not a loop"
    );
}

#[tokio::test]
async fn simulated_account_old_unknown_link_clears_when_reopened_watch_has_no_link() {
    let mock = MockTransport::new();
    let acc_http = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
    let inst_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/instruments";
    let link_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/link";

    mock.push_get(inst_path, ok_reply(instruments_json()));
    mock.push_get(
        acc_http,
        ok_reply(json!({
            "path": ACCOUNT,
            "adapter": "sim",
            "broker": "TickBrew",
            "environment": "sim",
            "account": "SIM-001",
            "owner": "alice",
            "oms": "hedging",
            "currency": "USD"
        })),
    );

    // Session 1: engine link lost -> Gateway pushes unknown/disconnected, then Gateway restarts (WS closes).
    mock.push_ws(
        link_path,
        vec![
            Ok(Some(link_json("unknown", false, 10).to_string())),
            Err(ClientError::ServerClosed),
        ],
    );
    // Session 2: Gateway restarted with healthy engine -> simulated account link watch opens and sends nothing.
    mock.push_ws(link_path, vec![]);

    let client = Arc::new(
        Client::with_transport("http://127.0.0.1:1", "t", SharedMock(mock.clone())).unwrap(),
    );
    let notify = Arc::new(tokio::sync::Notify::new());
    let n = notify.clone();
    let feed = AccountFeed::start(client, ACCOUNT, SHORT, move || n.notify_waiters());

    // After reopen with no link on the restarted Gateway, the old unknown value must be cleared.
    within(async {
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let v = feed.view();
            if v.account_link() == AccountLink::NoneReported
                && mock.get_paths.lock().unwrap().iter().any(|p| p == acc_http)
            {
                return;
            }
            notified.await;
        }
    })
    .await;

    let v = feed.view();
    assert_eq!(v.account_link(), AccountLink::NoneReported);
    assert!(v.link.value.is_none());
    assert_eq!(v.link.status, StreamStatus::Loading);
}

#[tokio::test]
async fn reopened_link_watch_with_fresh_link_keeps_it_current() {
    let mock = MockTransport::new();
    let acc_http = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
    let inst_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/instruments";
    let link_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/link";

    mock.push_get(inst_path, ok_reply(instruments_json()));
    // Even if GET <account> races and returns no link, a WS link message makes it Current and
    // must never be cleared by an older probe.
    mock.push_get(
        acc_http,
        ok_reply(json!({
            "path": ACCOUNT,
            "adapter": "sim",
            "broker": "TickBrew",
            "environment": "sim",
            "account": "SIM-001",
            "owner": "alice",
            "oms": "hedging",
            "currency": "USD",
            "link": {"state": "unknown", "connected": false, "ts_event": 20}
        })),
    );

    mock.push_ws(
        link_path,
        vec![
            Ok(Some(link_json("unknown", false, 10).to_string())),
            Err(ClientError::ServerClosed),
        ],
    );
    mock.push_ws(
        link_path,
        vec![Ok(Some(link_json("unknown", false, 20).to_string()))],
    );

    let client = Arc::new(
        Client::with_transport("http://127.0.0.1:1", "t", SharedMock(mock.clone())).unwrap(),
    );
    let notify = Arc::new(tokio::sync::Notify::new());
    let n = notify.clone();
    let feed = AccountFeed::start(client, ACCOUNT, SHORT, move || n.notify_waiters());

    wait_for(&notify, || {
        let v = feed.view();
        v.link.status == StreamStatus::Current
            && v.link.value.as_ref().is_some_and(|l| l.ts_event == 20)
    })
    .await;

    let v = feed.view();
    assert!(matches!(
        v.account_link(),
        AccountLink::Current(l) if l.state == "unknown" && !l.connected && l.ts_event == 20
    ));
}

#[test]
fn null_link_frame_clears_engine_link_lost_without_failing_stream() {
    let mut store = AccountStore::new(ACCOUNT);

    // Gateway announces engine link lost on a simulated account.
    assert!(store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("unknown", false, 10)),
    ));
    assert!(matches!(
        store.view().account_link(),
        AccountLink::Current(l) if l.state == "unknown" && !l.connected && l.ts_event == 10
    ));

    // Gateway reconnects and takes back the loss with nulls on the open watch.
    assert!(store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": ACCOUNT,
            "state": null,
            "connected": null,
            "ts_event": null,
        })),
    ));
    let v = store.view();
    assert_eq!(v.account_link(), AccountLink::NoneReported);
    assert!(v.link.value.is_none());
    assert_eq!(v.link.status, StreamStatus::Loading);
    assert!(!v.account_link().is_fault());
    assert!(!v.account_link().is_stale());

    // A partial-null frame is still a decode error (Failed).
    assert!(store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": ACCOUNT,
            "state": null,
            "connected": true,
            "ts_event": null,
        })),
    ));
    assert!(matches!(
        store.view().link.status,
        StreamStatus::Failed { .. }
    ));
}

#[test]
fn engine_restarted_records_are_grouped_at_end_of_link_loss_and_not_repeated_on_reconnect() {
    use tickbrew_client_core::EngineRestartLoss;

    let mut store = AccountStore::new(ACCOUNT);

    // 1. Engine link drops on a simulated account.
    assert!(store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("unknown", false, 10)),
    ));

    // Records marked only `unknown` (engine_link_lost or no reason) must NOT be counted.
    let mut pos_lost = real_position_json("P-only-lost", 100, "unknown", "1");
    pos_lost["unknown_reason"] = json!("engine_link_lost");
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "position_update", "position": pos_lost})),
    );
    let mut ord_lost = order_json("O-only-lost", "unknown");
    ord_lost["unknown_reason"] = json!("engine_link_lost");
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "order_update", "order": ord_lost})),
    );

    // External orders are NOT counted even if an update carries `engine_restarted`.
    let mut ext_gone = external_order_json("E-1", "unknown");
    ext_gone["unknown_reason"] = json!("engine_restarted");
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({"type": "external_order_update", "external_order": ext_gone})),
    );
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({"type": "snapshot", "external_orders": []})),
    );

    // Two positions leave with `engine_restarted` before their list snapshot.
    for (id, ts) in [("P-1", 100), ("P-2", 200)] {
        let mut p = real_position_json(id, ts, "unknown", "2");
        p["unknown_reason"] = json!("engine_restarted");
        store.apply(
            AccountStream::Positions,
            WatchEvent::Message(json!({"type": "position_update", "position": p})),
        );
    }
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "snapshot", "positions": []})),
    );

    // One order leaves with `engine_restarted` before its list snapshot.
    let mut o1 = order_json("O-1", "unknown");
    o1["unknown_reason"] = json!("engine_restarted");
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "order_update", "order": o1})),
    );
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
    );

    // Still grouped while engine link loss has not ended yet!
    assert_eq!(store.view().restart_loss, None);

    // End of the loss on a simulated account (null link frame) publishes the grouped count once.
    assert!(store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": ACCOUNT,
            "state": null,
            "connected": null,
            "ts_event": null,
        })),
    ));
    let published = store
        .view()
        .restart_loss
        .expect("grouped loss should publish once link clears");
    assert!(published.restart_id > 0);
    assert_eq!(published.positions, 2);
    assert_eq!(published.orders, 1);

    // Gateway reconnect (Resyncing -> Open -> fresh snapshots) never bumps or repeats the loss.
    store.apply(
        AccountStream::Orders,
        WatchEvent::Resyncing {
            cause: ClientError::ServerClosed,
            wait: Duration::from_secs(1),
        },
    );
    store.apply(AccountStream::Orders, WatchEvent::Open);
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
    );
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "snapshot", "positions": []})),
    );
    assert_eq!(
        store.view().restart_loss,
        Some(EngineRestartLoss {
            restart_id: published.restart_id,
            positions: 2,
            orders: 1,
        })
    );
}

#[test]
fn engine_restarted_late_update_after_link_clear_merges_into_same_restart_episode() {
    use tickbrew_client_core::EngineRestartLoss;

    let mut store = AccountStore::new(ACCOUNT);

    store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("unknown", false, 10)),
    );
    let mut p1 = real_position_json("P-1", 100, "unknown", "2");
    p1["unknown_reason"] = json!("engine_restarted");
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "position_update", "position": p1})),
    );
    // Link clears before the order watch delivers its `engine_restarted` update.
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": ACCOUNT,
            "state": null,
            "connected": null,
            "ts_event": null,
        })),
    );
    let published = store
        .view()
        .restart_loss
        .expect("loss should publish once link clears");
    assert!(published.restart_id > 0);
    assert_eq!(published.positions, 1);
    assert_eq!(published.orders, 0);

    // Order update arrives from the same restart: merges into the same `restart_id`.
    let mut o1 = order_json("O-1", "unknown");
    o1["unknown_reason"] = json!("engine_restarted");
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "order_update", "order": o1})),
    );
    assert_eq!(
        store.view().restart_loss,
        Some(EngineRestartLoss {
            restart_id: published.restart_id,
            positions: 1,
            orders: 1,
        })
    );

    // Plain `unknown` after recovery is NOT counted.
    let mut o2 = order_json("O-2", "unknown");
    o2["unknown_reason"] = json!("deadline_expired");
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "order_update", "order": o2})),
    );
    assert_eq!(
        store.view().restart_loss,
        Some(EngineRestartLoss {
            restart_id: published.restart_id,
            positions: 1,
            orders: 1,
        })
    );
}

#[test]
fn link_socket_reconnect_during_unknown_keeps_held_restart_positions() {
    let mut store = AccountStore::new(ACCOUNT);

    // 1. Engine link drops (`unknown`) -> episode starts.
    assert!(store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("unknown", false, 10)),
    ));

    // 2. Two positions leave with `engine_restarted` and are held while link is `unknown`.
    for (id, ts) in [("P-1", 100), ("P-2", 200)] {
        let mut p = real_position_json(id, ts, "unknown", "2");
        p["unknown_reason"] = json!("engine_restarted");
        store.apply(
            AccountStream::Positions,
            WatchEvent::Message(json!({"type": "position_update", "position": p})),
        );
    }
    assert_eq!(store.view().restart_loss, None);

    // 3. The link socket alone drops and reopens, reporting `unknown` again for the SAME loss.
    assert!(store.apply(
        AccountStream::Link,
        WatchEvent::Resyncing {
            cause: ClientError::ServerClosed,
            wait: Duration::from_millis(250),
        },
    ));
    store.apply(AccountStream::Link, WatchEvent::Open);
    assert!(store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("unknown", false, 10)),
    ));
    assert_eq!(store.view().restart_loss, None);

    // 4. Engine link clears -> the two held positions MUST still be reported!
    assert!(store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": ACCOUNT,
            "state": null,
            "connected": null,
            "ts_event": null,
        })),
    ));
    let loss = store.view().restart_loss.expect(
        "held positions must not be dropped when the link socket reconnects during unknown",
    );
    assert_eq!(loss.positions, 2);
    assert_eq!(loss.orders, 0);
}

#[test]
fn restarted_updates_while_link_socket_down_stay_grouped_with_later_updates() {
    let mut store = AccountStore::new(ACCOUNT);

    // 1. Engine link drops (`unknown`), then the link socket itself disconnects.
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("unknown", false, 10)),
    );
    store.apply(
        AccountStream::Link,
        WatchEvent::Resyncing {
            cause: ClientError::ServerClosed,
            wait: Duration::from_millis(250),
        },
    );

    // 2. While the link socket is down (last known value is still `unknown`), two positions arrive.
    // They must stay held, NOT be published immediately.
    for (id, ts) in [("P-1", 100), ("P-2", 200)] {
        let mut p = real_position_json(id, ts, "unknown", "2");
        p["unknown_reason"] = json!("engine_restarted");
        store.apply(
            AccountStream::Positions,
            WatchEvent::Message(json!({"type": "position_update", "position": p})),
        );
    }
    assert_eq!(
        store.view().restart_loss,
        None,
        "updates arriving while the link socket is down must stay held while last known link value is unknown"
    );

    // 3. Link socket reopens and reports `unknown` again; one order of the same loss arrives.
    store.apply(AccountStream::Link, WatchEvent::Open);
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("unknown", false, 10)),
    );
    let mut o1 = order_json("O-1", "unknown");
    o1["unknown_reason"] = json!("engine_restarted");
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "order_update", "order": o1})),
    );
    assert_eq!(store.view().restart_loss, None);

    // 4. Engine link clears -> ONE notice with the total (2 positions + 1 order).
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": ACCOUNT,
            "state": null,
            "connected": null,
            "ts_event": null,
        })),
    );
    let first = store
        .view()
        .restart_loss
        .expect("loss must publish once link clears");
    assert_eq!(first.positions, 2);
    assert_eq!(first.orders, 1);

    // 5. Also verify `clear_stale_link` still works when the link came back while its socket was down.
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("unknown", false, 20)),
    );
    store.apply(
        AccountStream::Link,
        WatchEvent::Resyncing {
            cause: ClientError::ServerClosed,
            wait: Duration::from_millis(250),
        },
    );
    let mut p3 = real_position_json("P-3", 300, "unknown", "1");
    p3["unknown_reason"] = json!("engine_restarted");
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "position_update", "position": p3})),
    );
    assert_eq!(store.view().restart_loss, Some(first.clone()));
    assert!(store.clear_stale_link());
    let second = store
        .view()
        .restart_loss
        .expect("clear_stale_link must publish held loss");
    assert_ne!(second.restart_id, first.restart_id);
    assert_eq!(second.positions, 1);
    assert_eq!(second.orders, 0);
}

#[test]
fn restart_id_is_unique_across_account_stores_in_same_process() {
    let mut store_a = AccountStore::new(ACCOUNT);
    store_a.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("unknown", false, 10)),
    );
    let mut p1 = real_position_json("P-1", 100, "unknown", "1");
    p1["unknown_reason"] = json!("engine_restarted");
    store_a.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "position_update", "position": p1})),
    );
    store_a.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": ACCOUNT,
            "state": null,
            "connected": null,
            "ts_event": null,
        })),
    );
    let loss_a = store_a.view().restart_loss.expect("first store loss");

    let mut store_b = AccountStore::new(ACCOUNT);
    store_b.apply(
        AccountStream::Link,
        WatchEvent::Message(link_json("unknown", false, 20)),
    );
    let mut p2 = real_position_json("P-2", 200, "unknown", "1");
    p2["unknown_reason"] = json!("engine_restarted");
    store_b.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "position_update", "position": p2})),
    );
    store_b.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": ACCOUNT,
            "state": null,
            "connected": null,
            "ts_event": null,
        })),
    );
    let loss_b = store_b.view().restart_loss.expect("second store loss");

    assert_ne!(
        loss_a.restart_id, loss_b.restart_id,
        "restart_id must be unique in the process across recreated AccountStore instances"
    );
}
