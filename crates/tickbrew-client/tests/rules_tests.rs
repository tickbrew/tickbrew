//! Pure rule tests (K5a) using real Gateway JSON bodies decoded through `tickbrew-client-core` stores.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use jiff::{civil::date, tz::TimeZone};
use serde_json::json;
use tickbrew_client::{
    rules::{
        BadgeTone, BannerTone, OrderFilter, PnlSign, PriceDirection, QuoteFlashState,
        SYMBOL_SEARCH_LIMIT, SideTone, TagTone, WATCHLIST_DEFAULT_LIMIT, account_link_badge,
        build_account_summary, build_order_rows, build_position_rows, build_watchlist_rows,
        compare_decimal_price, decimal_spread, extract_group_symbol_targets, format_timestamp_ns,
        initial_selected_account, instrument_key, pnl_sign, rebind_ops_for_account,
        required_quote_instruments, search_instruments, stream_banner, unbind_other_account_ops,
        watchlist_add_symbol_settings, watchlist_remove_symbol_settings, worst_stream_banner,
    },
    state::AccountOption,
};
use tickbrew_client_core::{
    AccountStore, AccountStream, ApiError, ClientError, QuoteStore, StreamStatus, WatchEvent,
    Workspace, WorkspaceOp,
    types::{InstrumentEntry, Instruments},
};

const ACC_A: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const ACC_B: &str = "adapter:/cTrader/Fusion%20Markets/demo/49906084";

fn decode_instruments(raw: serde_json::Value) -> Instruments {
    serde_json::from_value(raw).expect("valid Gateway instruments body")
}

fn sample_instruments_json(
    account: &str,
    entries: &[(&str, &str, Option<&str>)],
) -> serde_json::Value {
    let list: Vec<serde_json::Value> = entries
        .iter()
        .map(|(kind, sym, desc)| {
            let encoded = sym.replace('/', "%2F").replace(' ', "%20");
            let mut obj = json!({
                "path": format!("{account}/instruments/{kind}/{encoded}"),
                "symbol": sym,
                "kind": kind,
                "quote_currency": "USD",
                "price_precision": 5,
                "tick_size": "0.00001",
                "size_increment": "1"
            });
            if let Some(d) = desc {
                obj["description"] = json!(d);
            }
            obj
        })
        .collect();
    json!({ "instruments": list })
}

fn quote_view_from_gateway(
    path: &str,
    bid: &str,
    ask: &str,
    ts_event: u64,
) -> tickbrew_client_core::QuoteView {
    let mut store = QuoteStore::new(&format!("{path}/quotes"));
    store.apply(WatchEvent::Message(json!({
        "type": "quote",
        "path": path,
        "bid": bid,
        "ask": ask,
        "ts_event": ts_event
    })));
    store.view()
}

fn account_options() -> Vec<AccountOption> {
    vec![
        AccountOption {
            path: ACC_A.to_owned(),
            title: "SIM-001".to_owned(),
            broker: Some("TickBrew".to_owned()),
            environment: Some("sim".to_owned()),
            currency: Some("USD".to_owned()),
        },
        AccountOption {
            path: ACC_B.to_owned(),
            title: "49906084".to_owned(),
            broker: Some("Fusion Markets".to_owned()),
            environment: Some("demo".to_owned()),
            currency: Some("EUR".to_owned()),
        },
    ]
}

#[test]
fn rule1_required_quote_instruments_covers_bindings_unlinked_views_and_watchlist_defaults() {
    let mut ws = Workspace::first("alice", "main");
    // Build 25 instruments on ACC_A through AccountStore.
    let mut store = AccountStore::new(ACC_A);
    let specs: Vec<(String, String)> = (1..=25)
        .map(|i| ("cfd".to_owned(), format!("SYM{i:02}")))
        .collect();
    let refs: Vec<(&str, &str, Option<&str>)> = specs
        .iter()
        .map(|(k, s)| (k.as_str(), s.as_str(), None))
        .collect();
    store.apply_instruments(Ok(decode_instruments(sample_instruments_json(
        ACC_A, &refs,
    ))));
    let instruments = store.view().instruments.items;

    // Bind group A to SYM25 (outside the first 20).
    let sym25 = format!("{ACC_A}/instruments/cfd/SYM25");
    ws.apply(&[WorkspaceOp::Bind {
        group: Some("A".to_owned()),
        view: None,
        instrument: Some(sym25.clone()),
    }])
    .unwrap();

    // Without watchlist `symbols`, default is first 20 + group A's SYM25 = 21 unique feeds.
    let needed = required_quote_instruments(&ws, Some(ACC_A), &instruments);
    assert_eq!(needed.len(), WATCHLIST_DEFAULT_LIMIT + 1);
    assert!(needed.contains(&sym25));
    assert!(needed.contains(&format!("{ACC_A}/instruments/cfd/SYM01")));
    assert!(needed.contains(&format!("{ACC_A}/instruments/cfd/SYM20")));
    assert!(!needed.contains(&format!("{ACC_A}/instruments/cfd/SYM21")));

    // Set explicit symbols on the watchlist -> only those + bound instruments are needed.
    let watchlist_id = ws
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .unwrap()
        .id
        .clone();
    ws.apply(&[WorkspaceOp::SetView {
        id: watchlist_id,
        settings: Some(json!({ "symbols": ["cfd/SYM02", "cfd/SYM25"] })),
        link_group: None,
    }])
    .unwrap();
    let needed = required_quote_instruments(&ws, Some(ACC_A), &instruments);
    assert_eq!(needed.len(), 2, "SYM25 is shared and deduplicated");
    assert!(needed.contains(&format!("{ACC_A}/instruments/cfd/SYM02")));
    assert!(needed.contains(&sym25));

    // Selecting another account returns no feeds for the old account.
    let needed_b = required_quote_instruments(&ws, Some(ACC_B), &[]);
    assert!(
        needed_b.iter().all(|p| p.starts_with(ACC_B)),
        "must never request quote feeds for a different account: {needed_b:?}"
    );
    assert!(required_quote_instruments(&ws, None, &instruments).is_empty());
}

#[test]
fn rule2_selected_account_and_rebind_follow_contract() {
    let accounts = account_options();
    let mut ws = Workspace::first("alice", "main");

    // No bindings -> picks first readable account.
    assert_eq!(
        initial_selected_account(&ws, &accounts).as_deref(),
        Some(ACC_A)
    );

    // Link group A bound to ACC_B -> picks ACC_B.
    ws.apply(&[WorkspaceOp::Bind {
        group: Some("A".to_owned()),
        view: None,
        instrument: Some(format!("{ACC_B}/instruments/cfd/EURUSD")),
    }])
    .unwrap();
    assert_eq!(
        initial_selected_account(&ws, &accounts).as_deref(),
        Some(ACC_B)
    );

    // Add a second link group B bound to an instrument that ACC_A does not have.
    ws.apply(&[
        WorkspaceOp::SetLinkGroup {
            id: "B".to_owned(),
            color: Some("#f59e0b".to_owned()),
        },
        WorkspaceOp::Bind {
            group: Some("B".to_owned()),
            view: None,
            instrument: Some(format!("{ACC_B}/instruments/cfd/XAUUSD")),
        },
    ])
    .unwrap();

    // Extract targets before unbinding old account.
    let targets = extract_group_symbol_targets(&ws);
    assert_eq!(targets.get("A").map(String::as_str), Some("cfd/EURUSD"));
    assert_eq!(targets.get("B").map(String::as_str), Some("cfd/XAUUSD"));

    // Immediate unbind of old account drops ACC_B bindings when switching to ACC_A.
    let unbind = unbind_other_account_ops(&ws, ACC_A);
    assert!(!unbind.is_empty());
    ws.apply(&unbind).unwrap();
    assert!(ws.live.bindings.is_empty());

    // Once ACC_A instruments arrive (has EURUSD, lacks XAUUSD), rebind maps A and leaves B unbound.
    let mut store = AccountStore::new(ACC_A);
    store.apply_instruments(Ok(decode_instruments(sample_instruments_json(
        ACC_A,
        &[
            ("cfd", "EURUSD", Some("Euro vs US Dollar")),
            ("cfd", "SYN", None),
        ],
    ))));
    let rebind = rebind_ops_for_account(&ws, &targets, ACC_A, &store.view().instruments.items);
    ws.apply(&rebind).unwrap();
    assert_eq!(
        ws.live.bindings.get("A").map(String::as_str),
        Some(format!("{ACC_A}/instruments/cfd/EURUSD").as_str())
    );
    assert!(!ws.live.bindings.contains_key("B"));
}

#[test]
fn rule2_account_link_badge_quiet_warning_lost_gateway_and_none_reported() {
    // Simulated account: no link reported -> shows nothing.
    let mut sim_store = AccountStore::new(ACC_A);
    sim_store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
    );
    assert_eq!(account_link_badge(Some(&sim_store.view())), None);

    // Lost Gateway on simulated account -> warning with cause in tooltip.
    sim_store.apply(
        AccountStream::Link,
        WatchEvent::Resyncing {
            cause: ClientError::ServerClosed,
            wait: Duration::from_millis(250),
        },
    );
    let badge = account_link_badge(Some(&sim_store.view())).expect("lost gateway badge");
    assert_eq!(badge.tone, BadgeTone::Warning);
    assert!(badge.tooltip.contains("server closed"));

    // Broker account: current -> quiet; catching_up / incomplete / unknown -> warning.
    let mut broker_store = AccountStore::new(ACC_B);
    for (state, connected, expected_tone) in [
        ("current", true, BadgeTone::Quiet),
        ("catching_up", true, BadgeTone::Warning),
        ("incomplete", true, BadgeTone::Warning),
        ("unknown", false, BadgeTone::Warning),
    ] {
        broker_store.apply(
            AccountStream::Link,
            WatchEvent::Message(json!({
                "type": "link",
                "path": ACC_B,
                "state": state,
                "connected": connected,
                "ts_event": 1_765_000_000_000_000_000_u64
            })),
        );
        let badge = account_link_badge(Some(&broker_store.view())).expect("link badge");
        assert_eq!(badge.tone, expected_tone, "state={state}");
        assert!(
            badge.text.contains(state),
            "text={} state={state}",
            badge.text
        );
        assert!(!badge.tooltip.is_empty());
    }
}

#[test]
fn rule3_symbol_search_prefix_first_description_and_cap_50() {
    let mut store = AccountStore::new(ACC_A);
    let mut entries: Vec<(String, String, Option<String>)> = vec![
        (
            "cfd".into(),
            "USDEUR".into(),
            Some("US Dollar vs Euro".into()),
        ),
        (
            "cfd".into(),
            "EURUSD".into(),
            Some("Euro vs US Dollar".into()),
        ),
        ("cfd".into(), "EUR".into(), Some("Euro index".into())),
        (
            "cfd".into(),
            "XAUUSD".into(),
            Some("EUR-denominated Gold".into()),
        ),
        ("cfd".into(), "GBPUSD".into(), Some("British Pound".into())),
    ];
    for i in 0..80 {
        entries.push(("cfd".into(), format!("AAA{i:02}"), Some("Filler".into())));
    }
    let refs: Vec<(&str, &str, Option<&str>)> = entries
        .iter()
        .map(|(k, s, d)| (k.as_str(), s.as_str(), d.as_deref()))
        .collect();
    store.apply_instruments(Ok(decode_instruments(sample_instruments_json(
        ACC_A, &refs,
    ))));
    let items: Vec<Arc<InstrumentEntry>> = (*store.view().instruments.items).clone();

    let hits = search_instruments(&items, "eur", SYMBOL_SEARCH_LIMIT);
    let syms: Vec<&str> = hits.iter().map(|i| i.symbol.as_str()).collect();
    assert_eq!(syms, vec!["EUR", "EURUSD", "XAUUSD", "USDEUR"]);

    // Empty query caps at 50 rows.
    let all = search_instruments(&items, "", SYMBOL_SEARCH_LIMIT);
    assert_eq!(all.len(), 50);
}

#[test]
fn rule4_decimal_spread_flash_and_watchlist_rows() {
    // Exact decimal subtraction (no f64 artifacts like 0.00019999999999997797).
    assert_eq!(
        decimal_spread("1.08500", "1.08520").as_deref(),
        Some("0.00020")
    );
    assert_eq!(decimal_spread("100.00", "100.25").as_deref(), Some("0.25"));
    assert_eq!(decimal_spread("1.10", "1.10").as_deref(), Some("0.00"));
    assert_eq!(decimal_spread("0.1", "0.3").as_deref(), Some("0.2"));
    assert_eq!(decimal_spread("bad", "1.0"), None);

    assert_eq!(
        compare_decimal_price("1.08500", "1.08505"),
        Some(PriceDirection::Up)
    );
    assert_eq!(
        compare_decimal_price("1.08505", "1.08500"),
        Some(PriceDirection::Down)
    );
    assert_eq!(compare_decimal_price("1.08500", "1.08500"), None);

    assert_eq!(pnl_sign("12.50"), Some(PnlSign::Positive));
    assert_eq!(pnl_sign("-0.01"), Some(PnlSign::Negative));
    assert_eq!(pnl_sign("0.00"), Some(PnlSign::Zero));

    // Watchlist rows + flash transitions.
    let mut store = AccountStore::new(ACC_A);
    store.apply_instruments(Ok(decode_instruments(sample_instruments_json(
        ACC_A,
        &[
            ("cfd", "EURUSD", Some("Euro vs US Dollar")),
            ("cfd", "BTC/USD", Some("Bitcoin")),
        ],
    ))));
    let instruments = store.view().instruments.items;
    let eur_path = format!("{ACC_A}/instruments/cfd/EURUSD");
    let btc_path = format!("{ACC_A}/instruments/cfd/BTC%2FUSD");

    let mut quotes = BTreeMap::new();
    quotes.insert(
        eur_path.clone(),
        quote_view_from_gateway(&eur_path, "1.08500", "1.08520", 1_765_000_000_000_000_000),
    );

    let rows = build_watchlist_rows(None, Some(&eur_path), ACC_A, &instruments, &quotes);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].symbol, "EURUSD");
    assert_eq!(rows[0].bid, "1.08500");
    assert_eq!(rows[0].ask, "1.08520");
    assert_eq!(rows[0].spread, "0.00020");
    assert!(rows[0].is_bound);
    assert_eq!(rows[1].symbol, "BTC/USD");
    assert_eq!(rows[1].symbol_key, instrument_key("cfd", "BTC/USD"));
    assert_eq!(rows[1].instrument_path, btc_path);
    assert_eq!(rows[1].bid, "—");
    assert!(!rows[1].is_bound);

    // Add & remove watchlist symbols preserve percent-encoding and other settings.
    let added = watchlist_add_symbol_settings(
        Some(&json!({"symbols": ["cfd/EURUSD"], "extra_key": 1})),
        &instruments,
        "cfd/BTC%2FUSD",
    );
    assert_eq!(added["symbols"], json!(["cfd/EURUSD", "cfd/BTC%2FUSD"]));
    assert_eq!(added["extra_key"], json!(1));

    let removed = watchlist_remove_symbol_settings(Some(&added), &instruments, "cfd/EURUSD");
    assert_eq!(removed["symbols"], json!(["cfd/BTC%2FUSD"]));

    // Quote flash: initial quote sets baseline (no flash), tick up flashes Up, expires after duration.
    let mut flashes = QuoteFlashState::new();
    assert!(!flashes.update(&quotes, 10.0));
    assert_eq!(flashes.bid_flash(&eur_path, 10.0), None);

    quotes.insert(
        eur_path.clone(),
        quote_view_from_gateway(&eur_path, "1.08510", "1.08515", 1_765_000_001_000_000_000),
    );
    assert!(flashes.update(&quotes, 10.1));
    assert_eq!(
        flashes.bid_flash(&eur_path, 10.1).map(|(d, _)| d),
        Some(PriceDirection::Up)
    );
    assert_eq!(
        flashes.ask_flash(&eur_path, 10.1).map(|(d, _)| d),
        Some(PriceDirection::Down)
    );
    assert_eq!(flashes.bid_flash(&eur_path, 11.0), None);
}

#[test]
fn rule5_positions_filtering_owner_tags_unrealized_pnl_virtual_mixed_and_unknown() {
    let mut store = AccountStore::new(ACC_A);
    let ts_today = 1_766_599_200_000_000_000_u64; // 2025-12-24T18:00:00Z
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "positions": [
                {
                    "position_id": "P-1",
                    "path": ACC_A,
                    "symbol": "EURUSD",
                    "state": "open",
                    "side": "long",
                    "quantity": "10000",
                    "avg_px_open": "1.08500",
                    "realized_pnl": "0.00",
                    "currency": "USD",
                    "owner": "tickbrew",
                    "ts_opened": ts_today,
                    "ts_event": ts_today
                },
                {
                    "position_id": "P-2",
                    "path": ACC_A,
                    "symbol": "GBPUSD",
                    "state": "closed",
                    "side": "short",
                    "quantity": "5000",
                    "avg_px_open": "1.26500",
                    "realized_pnl": "42.50",
                    "currency": "USD",
                    "owner": "external",
                    "ts_opened": ts_today - 60_000_000_000,
                    "ts_closed": ts_today,
                    "ts_event": ts_today
                },
                {
                    "virtual": true,
                    "position_id": "virtual-XAUUSD",
                    "path": ACC_A,
                    "symbol": "XAUUSD",
                    "state": "mixed",
                    "side": "",
                    "quantity": "2",
                    "avg_px_open": "2640.50",
                    "realized_pnl": "-15.00",
                    "unrealized_pnl": "85.20",
                    "currency": "USD",
                    "position_ids": ["P-3", "P-4"],
                    "owners": {"P-3": "tickbrew", "P-4": "external"},
                    "unknown": false,
                    "sides": {
                        "long": {"quantity": "3", "avg_px_open": "2640.00", "position_ids": ["P-3"]},
                        "short": {"quantity": "1", "avg_px_open": "2642.00", "position_ids": ["P-4"]}
                    },
                    "ts_opened": ts_today + 1_000_000_000,
                    "ts_event": ts_today + 1_000_000_000
                },
                {
                    "position_id": "P-5",
                    "path": ACC_A,
                    "symbol": "USDJPY",
                    "state": "unknown",
                    "side": "short",
                    "quantity": "10000",
                    "avg_px_open": "157.20",
                    "realized_pnl": "0.00",
                    "currency": "USD",
                    "owner": "unknown",
                    "ts_opened": ts_today + 2_000_000_000,
                    "ts_event": ts_today + 2_000_000_000
                }
            ]
        })),
    );

    let tz = TimeZone::UTC;
    let today = date(2025, 12, 24);

    // Open by default excludes closed P-2.
    let open_rows = build_position_rows(&store.view().positions.items, false, &tz, today);
    assert_eq!(open_rows.len(), 3);
    assert!(!open_rows.iter().any(|r| r.symbol == "GBPUSD"));

    // Check EURUSD: tickbrew owner -> NO owner tag, absent unrealized PnL -> "—".
    let eur = open_rows.iter().find(|r| r.symbol == "EURUSD").unwrap();
    assert_eq!(eur.side_tone, SideTone::Up);
    assert_eq!(eur.unrealized_pnl, "—");
    assert_eq!(eur.owner_tag, None);

    // Check XAUUSD: Virtual + Mixed tags, unrealized PnL present, External owner tag.
    let xau = open_rows.iter().find(|r| r.symbol == "XAUUSD").unwrap();
    let kind_labels: Vec<&str> = xau.kind_tags.iter().map(|t| t.label.as_str()).collect();
    assert!(kind_labels.contains(&"Virtual"));
    assert!(kind_labels.contains(&"Mixed"));
    assert_eq!(xau.unrealized_pnl, "85.20");
    assert_eq!(xau.unrealized_sign, Some(PnlSign::Positive));
    assert_eq!(xau.realized_sign, Some(PnlSign::Negative));
    assert_eq!(
        xau.owner_tag.as_ref().map(|t| t.label.as_str()),
        Some("External")
    );

    // Check USDJPY: Unknown state tag + Unknown owner tag.
    let jpy = open_rows.iter().find(|r| r.symbol == "USDJPY").unwrap();
    assert!(jpy.kind_tags.iter().any(|t| t.label == "Unknown"));
    assert!(jpy.owner_tag.is_some());

    // Including closed adds GBPUSD with External tag.
    let all_rows = build_position_rows(&store.view().positions.items, true, &tz, today);
    assert_eq!(all_rows.len(), 4);
    let gbp = all_rows.iter().find(|r| r.symbol == "GBPUSD").unwrap();
    assert_eq!(
        gbp.owner_tag.as_ref().map(|t| t.label.as_str()),
        Some("External")
    );
}

#[test]
fn rule6_orders_unified_working_all_tags_and_tooltips() {
    let mut store = AccountStore::new(ACC_A);
    let ts = 1_766_599_200_000_000_000_u64;
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "orders": [
                {
                    "command_id": "cmd-local-pending",
                    "path": ACC_A,
                    "symbol": "EURUSD",
                    "side": "buy",
                    "order_type": "stop_limit",
                    "quantity": "10000",
                    "price": "1.09000",
                    "trigger_price": "1.08950",
                    "state": "emulated",
                    "custody": "local",
                    "commands": [{"command_id": "c-1", "op": "cancel", "state": "pending"}],
                    "history": [{"state": "emulated", "ts_event": ts + 10_000_000_000}]
                },
                {
                    "command_id": "cmd-local-inactive",
                    "path": ACC_A,
                    "symbol": "XAUUSD",
                    "side": "sell",
                    "order_type": "stop",
                    "quantity": "2",
                    "trigger_price": "2620.00",
                    "state": "emulated",
                    "custody": "local_inactive",
                    "history": [{"state": "emulated", "ts_event": ts + 20_000_000_000}]
                },
                {
                    "command_id": "cmd-unknown",
                    "path": ACC_A,
                    "symbol": "USDJPY",
                    "side": "buy",
                    "order_type": "limit",
                    "quantity": "5000",
                    "price": "156.50",
                    "state": "unknown",
                    "unknown_reason": "engine_link_lost",
                    "custody": "venue",
                    "history": [{"state": "forwarded", "ts_gateway": ts + 30_000_000_000}]
                },
                {
                    "command_id": "cmd-rejected",
                    "path": ACC_A,
                    "symbol": "GBPUSD",
                    "side": "sell",
                    "order_type": "limit",
                    "quantity": "1000",
                    "price": "1.25000",
                    "state": "rejected",
                    "reason": "insufficient margin",
                    "custody": "venue",
                    "history": [{"state": "rejected", "ts_event": ts + 40_000_000_000}]
                }
            ]
        })),
    );
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "external_orders": [
                {
                    "path": ACC_A,
                    "symbol": "AUDUSD",
                    "order_id": "EXT-1",
                    "owner": "external",
                    "side": "buy",
                    "order_type": "limit",
                    "quantity": "2000",
                    "filled_qty": "0",
                    "price": "0.62500",
                    "state": "accepted",
                    "ts_event": ts + 25_000_000_000
                }
            ]
        })),
    );

    let tz = TimeZone::UTC;
    let today = date(2025, 12, 24);
    let view = store.view();

    // Working excludes rejected, keeps emulated, unknown, and external.
    let working = build_order_rows(
        &view.orders.items,
        &view.external_orders.items,
        OrderFilter::Working,
        &tz,
        today,
    );
    assert_eq!(working.len(), 4);
    assert!(!working.iter().any(|r| r.id == "cmd-rejected"));

    // Local + Pending together on cmd-local-pending.
    let local_p = working
        .iter()
        .find(|r| r.id == "cmd-local-pending")
        .unwrap();
    let tags: Vec<&str> = local_p.tags.iter().map(|t| t.label.as_str()).collect();
    assert_eq!(tags, vec!["Local", "Pending"]);
    assert_eq!(local_p.trigger, "1.08950");

    // Local inactive tag.
    let local_in = working
        .iter()
        .find(|r| r.id == "cmd-local-inactive")
        .unwrap();
    assert_eq!(local_in.tags[0].label, "Local inactive");
    assert_eq!(local_in.tags[0].tone, TagTone::Warning);

    // Unknown tag + tooltip reason.
    let unk = working.iter().find(|r| r.id == "cmd-unknown").unwrap();
    assert!(unk.tags.iter().any(|t| t.label == "Unknown"));
    assert_eq!(unk.tooltip.as_deref(), Some("engine_link_lost"));

    // External tag.
    let ext = working.iter().find(|r| r.id == "EXT-1").unwrap();
    assert_eq!(ext.tags[0].label, "External");

    // All includes rejected with reason tooltip.
    let all = build_order_rows(
        &view.orders.items,
        &view.external_orders.items,
        OrderFilter::All,
        &tz,
        today,
    );
    assert_eq!(all.len(), 5);
    let rej = all.iter().find(|r| r.id == "cmd-rejected").unwrap();
    assert_eq!(rej.tooltip.as_deref(), Some("insufficient margin"));
}

#[test]
fn rule7_account_summary_fields_and_counts() {
    let mut store = AccountStore::new(ACC_B);
    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(json!({
            "type": "balance",
            "path": ACC_B,
            "currency": "EUR",
            "balance": "25430.75",
            "ts_event": 1_766_599_200_000_000_000_u64
        })),
    );
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": ACC_B,
            "state": "current",
            "connected": true,
            "ts_event": 1_766_599_200_000_000_000_u64
        })),
    );
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "positions": [
                {"position_id": "P-1", "path": ACC_B, "symbol": "EURUSD", "state": "open", "side": "long", "quantity": "1", "realized_pnl": "0", "currency": "EUR", "ts_opened": 1, "ts_event": 1},
                {"position_id": "P-2", "path": ACC_B, "symbol": "GBPUSD", "state": "closed", "side": "short", "quantity": "1", "realized_pnl": "5", "currency": "EUR", "ts_opened": 2, "ts_event": 2}
            ]
        })),
    );
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "orders": [
                {"command_id": "O-1", "path": ACC_B, "symbol": "EURUSD", "side": "buy", "order_type": "limit", "quantity": "1", "state": "accepted"},
                {"command_id": "O-2", "path": ACC_B, "symbol": "EURUSD", "side": "buy", "order_type": "limit", "quantity": "1", "state": "filled"}
            ]
        })),
    );
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "external_orders": [
                {"path": ACC_B, "symbol": "EURUSD", "order_id": "E-1", "side": "sell", "order_type": "limit", "quantity": "1", "filled_qty": "0", "state": "accepted", "ts_event": 3}
            ]
        })),
    );

    let meta = &account_options()[1];
    let view = store.view();
    let summary = build_account_summary(Some(meta), Some(&view));
    assert_eq!(summary.name, "49906084");
    assert_eq!(summary.broker, "Fusion Markets");
    assert_eq!(summary.environment, "demo");
    assert_eq!(summary.currency, "EUR");
    assert_eq!(summary.balance, "25430.75");
    assert_eq!(summary.link_state, "current");
    assert_eq!(summary.link_connection, "Up");
    assert_eq!(summary.open_positions, "1");
    assert_eq!(summary.working_orders, "2");
    assert_eq!(summary.banner, None);
}

#[test]
fn rule8_stream_banners_match_s6_exact_copy() {
    assert_eq!(stream_banner(&StreamStatus::Current), None);
    assert_eq!(stream_banner(&StreamStatus::Loading), None);

    let lost = stream_banner(&StreamStatus::LinkLost {
        cause: ClientError::ServerClosed,
    })
    .unwrap();
    assert_eq!(lost.text, "Link lost - last known data");
    assert_eq!(lost.tone, BannerTone::Warning);
    assert!(lost.tooltip.contains("server closed"));

    let unavail = stream_banner(&StreamStatus::NotAvailable {
        cause: ClientError::NotFound(ApiError {
            code: "not_found".into(),
            message: "account absent".into(),
        }),
    })
    .unwrap();
    assert_eq!(unavail.text, "Not available");
    assert!(unavail.tooltip.contains("account absent"));

    let revoked = stream_banner(&StreamStatus::Forbidden).unwrap();
    assert_eq!(revoked.text, "Access revoked");
    assert_eq!(revoked.tone, BannerTone::Error);

    let failed = stream_banner(&StreamStatus::Failed {
        cause: ClientError::Decode("bad json".into()),
    })
    .unwrap();
    assert_eq!(failed.text, "Cannot be read");
    assert!(failed.tooltip.contains("bad json"));

    let worst = worst_stream_banner([
        &StreamStatus::Current,
        &StreamStatus::LinkLost {
            cause: ClientError::Timeout,
        },
        &StreamStatus::Forbidden,
    ])
    .unwrap();
    assert_eq!(worst.text, "Access revoked");
}

#[test]
fn rule9_local_time_format_today_vs_other_day() {
    let tz = TimeZone::fixed(jiff::tz::offset(-6));
    let today = date(2025, 12, 24);
    // 2025-12-24 18:05:09 UTC -> 2025-12-24 12:05:09 -06:00 (same day)
    let same_day_ns = 1_766_599_509_000_000_000_u64;
    assert_eq!(format_timestamp_ns(same_day_ns, &tz, today), "12:05:09");

    // 2025-12-23 18:05:09 UTC -> 2025-12-23 12:05:09 -06:00 (previous day)
    let prev_day_ns = same_day_ns - 86_400_000_000_000;
    assert_eq!(
        format_timestamp_ns(prev_day_ns, &tz, today),
        "2025-12-23 12:05:09"
    );

    assert_eq!(format_timestamp_ns(0, &tz, today), "—");
}
