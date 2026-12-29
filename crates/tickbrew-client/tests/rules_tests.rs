//! Pure rule tests (K5a) using real Gateway JSON bodies decoded through `tickbrew-client-core` stores.

use std::{collections::BTreeMap, str::FromStr, sync::Arc, time::Duration};

use jiff::{civil::date, tz::TimeZone};
use rust_decimal::Decimal;
use serde_json::json;
use tickbrew_client::{
    rules::{
        BadgeTone, BannerTone, OrderFilter, PnlSign, PriceDirection, QuoteFlashState,
        SYMBOL_SEARCH_LIMIT, SideTone, TagTone, WATCHLIST_DEFAULT_LIMIT, account_link_badge,
        bar_legend, bar_precision, bars_since_text, build_account_summary, build_order_rows,
        build_position_rows, build_watchlist_rows, chart_lines, compare_decimal_price,
        decimal_spread, extract_group_symbol_targets, format_timestamp_ns,
        initial_selected_account, instrument_key, pnl_sign, rebind_ops_for_account,
        required_quote_instruments, search_instruments, stream_banner, unbind_other_account_ops,
        watchlist_add_symbol_settings, watchlist_remove_symbol_settings, worst_stream_banner,
    },
    state::AccountOption,
};
use tickbrew_client_core::{
    AccountStore, AccountStream, ApiError, Bar, ClientError, QuoteStore, StreamStatus, WatchEvent,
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
    for (state, connected, expected_tone, expected_text) in [
        ("current", true, BadgeTone::Quiet, "current"),
        ("catching_up", true, BadgeTone::Warning, "catching_up"),
        ("incomplete", true, BadgeTone::Warning, "incomplete"),
        ("unknown", false, BadgeTone::Warning, "Engine link lost"),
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
        assert_eq!(badge.text, expected_text, "state={state}");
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
    assert_eq!(xau.quantity, "L 3 / S 1");
    assert!(
        xau.accessible_name.contains("L 3 / S 1"),
        "mixed position accessible name must show both sides: {}",
        xau.accessible_name
    );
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

fn dec(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap()
}

fn chart_account() -> AccountStore {
    let ts = 1_766_599_200_000_000_000_u64;
    let mut store = AccountStore::new(ACC_A);
    let position = |id: &str, side: &str, price: &str, owner: &str, state: &str| {
        json!({"position_id": id, "path": ACC_A, "symbol": "EURUSD", "state": state, "side": side,
            "quantity": "10000", "avg_px_open": price, "owner": owner, "ts_opened": ts, "ts_event": ts})
    };
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "snapshot", "positions": [
            position("P-1", "long", "1.08000", "tickbrew", "open"),
            position("P-2", "short", "1.09000", "unknown", "open"),
            position("P-3", "long", "1.07000", "tickbrew", "unknown"),
        ]})),
    );
    let order = |id: &str, price: &str, state: &str, extra: serde_json::Value| {
        let mut order = json!({"command_id": id, "path": ACC_A, "symbol": "EURUSD", "side": "buy",
            "order_type": "limit", "quantity": "1", "price": price, "state": state, "custody": "venue"});
        for (key, value) in extra.as_object().unwrap() {
            order[key] = value.clone();
        }
        order
    };
    let netting = |leg: &str| {
        json!({"netting": {"status": "working", "legs": [
            {"client_order_id": "L-1", "kind": "close", "quantity": "1", "status": leg}]}})
    };
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": [
            order("O-1", "1.00010", "accepted", json!({})),
            order("O-2", "1.00020", "mystery", json!({})),
            order("O-3", "1.00030", "pending_cancel", json!({})),
            order("O-4", "1.00040", "working", netting("unknown")),
            order("O-5", "1.00050", "working", netting("accepted")),
            order("O-6", "1.00060", "unknown", json!({"unknown_reason": "engine_link_lost"})),
            order("O-7", "1.00070", "emulated", json!({"custody": "local_inactive"})),
            order("O-8", "1.00080", "partially_filled", json!({})),
        ]})),
    );
    let external = |id: &str, price: &str, state: &str| {
        json!({"path": ACC_A, "symbol": "EURUSD", "order_id": id, "owner": "external", "side": "buy",
            "order_type": "limit", "quantity": "1", "filled_qty": "0", "price": price, "state": state,
            "ts_event": ts})
    };
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({"type": "snapshot", "external_orders": [
            external("EXT-1", "1.00090", "working"),
            external("EXT-2", "1.00100", "mystery"),
        ]})),
    );
    store
}

#[test]
fn chart_lines_paint_only_what_is_settled_as_settled() {
    let store = chart_account();
    let lines = chart_lines(&store.view(), "EURUSD", &TimeZone::UTC, date(2025, 12, 24));
    let line = |price: &str| {
        let wanted = dec(price);
        lines
            .iter()
            .find(|line| line.price == wanted)
            .unwrap_or_else(|| panic!("no line at {price}: {lines:?}"))
    };
    // (price, unsettled, tone when settled)
    let expected = [
        ("1.08000", false, SideTone::Up),
        ("1.09000", true, SideTone::Down),
        ("1.07000", true, SideTone::Up),
        ("1.00010", false, SideTone::Up),
        ("1.00020", true, SideTone::Up),
        ("1.00030", true, SideTone::Up),
        ("1.00040", true, SideTone::Up),
        ("1.00050", false, SideTone::Up),
        ("1.00060", true, SideTone::Up),
        ("1.00070", true, SideTone::Up),
        ("1.00080", false, SideTone::Up),
        ("1.00090", false, SideTone::Up),
        ("1.00100", true, SideTone::Up),
    ];
    assert_eq!(lines.len(), expected.len(), "{lines:?}");
    for (price, unsettled, tone) in expected {
        let line = line(price);
        assert_eq!(line.unsettled, unsettled, "{price}: {line:?}");
        let tone = if unsettled { SideTone::Warning } else { tone };
        assert_eq!(line.tone, tone, "{price}: {line:?}");
        assert!(!line.old, "{price}");
    }
    assert_eq!(line("1.09000").title, "Short 10000 · Unknown");
}

#[test]
fn chart_lines_of_an_old_stream_say_old_data_in_the_painted_title_and_in_the_name() {
    let mut store = chart_account();
    store.apply(
        AccountStream::Orders,
        WatchEvent::Resyncing {
            cause: ClientError::ServerClosed,
            wait: Duration::from_secs(1),
        },
    );
    let lines = chart_lines(&store.view(), "EURUSD", &TimeZone::UTC, date(2025, 12, 24));
    let at = |price: &str| {
        let wanted = dec(price);
        lines.iter().find(|line| line.price == wanted).unwrap()
    };
    let old = at("1.00010");
    assert!(old.old);
    assert_eq!(old.title, "Buy Limit 1 · Old data");
    assert_eq!(
        old.accessible_name,
        "Chart line Buy Limit 1 · Old data at 1.00010"
    );
    // Another stream of the same account is current: nothing says old there.
    let current = at("1.00090");
    assert!(!current.old);
    assert_eq!(current.title, "Buy Limit 1 · External");
    assert_eq!(
        current.accessible_name,
        "Chart line Buy Limit 1 · External at 1.00090"
    );
    let position = at("1.08000");
    assert!(!position.old);
    assert_eq!(position.accessible_name, "Chart line Long 10000 at 1.08000");
}

#[test]
fn bar_legend_survives_tiny_opens_and_never_prints_a_negative_zero_or_a_double_sign() {
    let bar = |open: &str, close: &str| Bar {
        start_ns: 0,
        open: dec(open),
        high: dec(open).max(dec(close)),
        low: dec(open).min(dec(close)),
        close: dec(close),
        partial: false,
    };
    // 1e-28 as open: the change is a thousand trillion times the open, and times 100 does not fit.
    let tiny = bar(
        "0.0000000000000000000000000001",
        "0.1000000000000000000000000001",
    );
    let legend = bar_legend(&tiny, 5);
    assert!(legend.ends_with("+0.10000"), "{legend}");
    // A fall that rounds to nothing shows no minus.
    assert_eq!(
        bar_legend(&bar("1.00000", "0.99999"), 5),
        "O 1.00000  H 1.00000  L 0.99999  C 0.99999  -0.00001 (+0.00%)"
    );
    assert_eq!(
        bar_legend(&bar("1.00000", "0.99999"), 2),
        "O 1.00  H 1.00  L 0.99  C 0.99  +0.00 (+0.00%)"
    );
    assert_eq!(
        bar_legend(&bar("1.0000", "0.9500"), 4),
        "O 1.0000  H 1.0000  L 0.9500  C 0.9500  -0.0500 (-5.00%)"
    );
    // No percentage of an open that is not positive.
    assert_eq!(
        bar_legend(&bar("-1", "1"), 5),
        "O -1.00000  H 1.00000  L -1.00000  C 1.00000  +2.00000"
    );
    assert_eq!(
        bar_legend(&bar("0", "1"), 1),
        "O 0.0  H 1.0  L 0.0  C 1.0  +1.0"
    );
    assert_eq!(
        bar_legend(&bar("-2", "-3"), 0),
        "O -2  H -2  L -3  C -3  -1"
    );
}

#[test]
fn item4_account_summary_shows_dash_when_stream_truth_unknown() {
    let meta = &account_options()[1];

    // Lost before first snapshot -> "—", never "0".
    let mut lost_before = AccountStore::new(ACC_B);
    for stream in [
        AccountStream::Positions,
        AccountStream::Orders,
        AccountStream::ExternalOrders,
    ] {
        lost_before.apply(
            stream,
            WatchEvent::Resyncing {
                cause: ClientError::ServerClosed,
                wait: Duration::from_millis(100),
            },
        );
    }
    let s = build_account_summary(Some(meta), Some(&lost_before.view()));
    assert_eq!(s.open_positions, "—");
    assert_eq!(s.working_orders, "—");

    // Forbidden -> "—", never "0".
    let mut forbidden = AccountStore::new(ACC_B);
    forbidden.apply(AccountStream::Positions, WatchEvent::Forbidden);
    forbidden.apply(AccountStream::Orders, WatchEvent::Forbidden);
    forbidden.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({"type": "snapshot", "external_orders": []})),
    );
    let s = build_account_summary(Some(meta), Some(&forbidden.view()));
    assert_eq!(s.open_positions, "—");
    assert_eq!(s.working_orders, "—");

    // Failed -> "—".
    let mut failed = AccountStore::new(ACC_B);
    failed.apply(
        AccountStream::Positions,
        WatchEvent::Failed(ClientError::Decode("bad".into())),
    );
    failed.apply(
        AccountStream::Orders,
        WatchEvent::Failed(ClientError::Decode("bad".into())),
    );
    failed.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({"type": "snapshot", "external_orders": []})),
    );
    let s = build_account_summary(Some(meta), Some(&failed.view()));
    assert_eq!(s.open_positions, "—");
    assert_eq!(s.working_orders, "—");

    // NotAvailable -> "—".
    let mut unavail = AccountStore::new(ACC_B);
    unavail.apply(
        AccountStream::Positions,
        WatchEvent::NotAvailable {
            cause: ClientError::NotFound(ApiError {
                code: "not_found".into(),
                message: "gone".into(),
            }),
            wait: Duration::from_millis(100),
        },
    );
    unavail.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
    );
    unavail.apply(
        AccountStream::ExternalOrders,
        WatchEvent::NotAvailable {
            cause: ClientError::NotFound(ApiError {
                code: "not_found".into(),
                message: "gone".into(),
            }),
            wait: Duration::from_millis(100),
        },
    );
    let s = build_account_summary(Some(meta), Some(&unavail.view()));
    assert_eq!(s.open_positions, "—");
    assert_eq!(s.working_orders, "—");

    // One order stream Current, the other still Loading -> working_orders is "—".
    let mut partial_orders = AccountStore::new(ACC_B);
    partial_orders.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
    );
    let s = build_account_summary(Some(meta), Some(&partial_orders.view()));
    assert_eq!(s.working_orders, "—");

    // LinkLost AFTER snapshot with records keeps the count.
    let mut kept = AccountStore::new(ACC_B);
    kept.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "positions": [{
                "position_id": "P-1", "path": ACC_B, "symbol": "EURUSD", "state": "open",
                "side": "long", "quantity": "1", "realized_pnl": "0", "currency": "EUR",
                "ts_opened": 1, "ts_event": 1
            }]
        })),
    );
    kept.apply(
        AccountStream::Positions,
        WatchEvent::Resyncing {
            cause: ClientError::ServerClosed,
            wait: Duration::from_millis(100),
        },
    );
    let s = build_account_summary(Some(meta), Some(&kept.view()));
    assert_eq!(s.open_positions, "1");
}

#[test]
fn item5_balanced_mixed_virtual_position_shows_both_sides() {
    let mut store = AccountStore::new(ACC_A);
    let ts = 1_766_599_200_000_000_000_u64;
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "positions": [{
                "virtual": true,
                "position_id": "virtual-EURUSD",
                "path": ACC_A,
                "symbol": "EURUSD",
                "state": "mixed",
                "side": "flat",
                "quantity": "0",
                "avg_px_open": null,
                "realized_pnl": "0.00",
                "unrealized_pnl": "10.00",
                "currency": "USD",
                "position_ids": ["P-1", "P-2"],
                "owners": {"P-1": "tickbrew", "P-2": "tickbrew"},
                "unknown": false,
                "sides": {
                    "long": {"quantity": "5", "avg_px_open": "1.08500", "position_ids": ["P-1"]},
                    "short": {"quantity": "5", "avg_px_open": "1.08600", "position_ids": ["P-2"]}
                },
                "ts_opened": ts,
                "ts_event": ts
            }]
        })),
    );
    let rows = build_position_rows(
        &store.view().positions.items,
        false,
        &TimeZone::UTC,
        date(2025, 12, 24),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].quantity, "L 5 / S 5");
    assert!(
        rows[0].accessible_name.contains("L 5 / S 5"),
        "accessible name must show both sides: {}",
        rows[0].accessible_name
    );
}

#[test]
fn bar_precision_is_the_largest_scale_of_the_four_prices() {
    let bar = |ohlc: [&str; 4]| Bar {
        start_ns: 0,
        open: dec(ohlc[0]),
        high: dec(ohlc[1]),
        low: dec(ohlc[2]),
        close: dec(ohlc[3]),
        partial: false,
    };
    assert_eq!(bar_precision(&bar(["1", "1", "1", "1"])), 0);
    assert_eq!(bar_precision(&bar(["1.1", "1.12345", "1", "1.12"])), 5);
    assert_eq!(bar_precision(&bar(["1.123", "1.2", "1", "1.1"])), 3);
    assert_eq!(bar_precision(&bar(["1.1", "1.2", "1.000", "1.1"])), 3);
}

#[test]
fn bars_since_text_gives_the_date_when_the_bars_began_on_another_day() {
    let since = 1_766_599_200_000_000_000_u64; // 2025-12-24T18:00:00Z
    let tz = TimeZone::UTC;
    assert_eq!(
        bars_since_text(since, "bid", &tz, date(2025, 12, 24)),
        "Bars since 18:00:00 - bid"
    );
    assert_eq!(
        bars_since_text(since, "bid", &tz, date(2025, 12, 25)),
        "Bars since 2025-12-24 18:00:00 - bid"
    );
    let west = TimeZone::fixed(jiff::tz::offset(-6));
    assert_eq!(
        bars_since_text(since, "bid", &west, date(2025, 12, 25)),
        "Bars since 2025-12-24 12:00:00 - bid"
    );
}

#[test]
fn item12_account_link_banner_tones_and_causes() {
    use tickbrew_client::rules::account_link_banner;

    let mut store = AccountStore::new(ACC_B);
    assert_eq!(account_link_banner(&store.view()), None);

    for (state, connected, expected_tone, expected_word) in [
        ("current", true, None, ""),
        ("catching_up", true, Some(BannerTone::Quiet), "catching up"),
        (
            "catching_up",
            false,
            Some(BannerTone::Warning),
            "disconnected",
        ),
        ("incomplete", true, Some(BannerTone::Warning), "incomplete"),
        (
            "unknown",
            true,
            Some(BannerTone::Warning),
            "engine link lost",
        ),
        ("current", false, Some(BannerTone::Warning), "disconnected"),
    ] {
        store.apply(
            AccountStream::Link,
            WatchEvent::Message(json!({
                "type": "link",
                "path": ACC_B,
                "state": state,
                "connected": connected,
                "ts_event": 1_766_599_200_000_000_000_u64
            })),
        );
        let banner = account_link_banner(&store.view());
        assert_eq!(
            banner.as_ref().map(|b| b.tone),
            expected_tone,
            "state={state} connected={connected}"
        );
        if let Some(b) = banner {
            assert!(
                b.text.to_ascii_lowercase().contains(expected_word),
                "expected {expected_word:?} in {:?} for ({state}, {connected})",
                b.text
            );
            assert!(!b.tooltip.is_empty());
        }
    }
}

#[test]
fn engine_is_down_and_single_notice_for_stopped_and_starting() {
    use tickbrew_client::rules::{
        ENGINE_LINK_LOST_TOOLTIP, account_link_badge_with_engine, account_link_banner_with_engine,
        build_account_summary_with_engine, engine_is_down,
    };
    use tickbrew_client_core::{ApiError, ClientError, EngineStore};

    let make_view = |payload: serde_json::Value| {
        let mut store = EngineStore::new();
        store.apply(WatchEvent::Message(payload));
        store.view()
    };

    assert!(!engine_is_down(None));

    // Loading and 404 are not down.
    let loading = EngineStore::new().view();
    assert!(!engine_is_down(Some(&loading)));
    let mut not_found = EngineStore::new();
    not_found.apply(WatchEvent::Failed(ClientError::NotFound(ApiError {
        code: "not_found".to_owned(),
        message: "unknown scheme".to_owned(),
    })));
    assert!(!engine_is_down(Some(&not_found.view())));

    // Running (no scheduled restart) and external are not down.
    let running = make_view(json!({
        "path": "engine:/",
        "state": "running",
        "exits": [],
        "next_start_at": null,
        "can_start": true
    }));
    assert!(!engine_is_down(Some(&running)));

    let external = make_view(json!({
        "path": "engine:/",
        "state": "external",
        "exits": [],
        "next_start_at": null,
        "can_start": false
    }));
    assert!(!engine_is_down(Some(&external)));

    // Stopped, starting, and running with a scheduled restart are down and show the single notice.
    let account_store = AccountStore::new(ACC_B);
    let account_view = account_store.view();
    for (state, cause, next_start_at) in [
        ("stopped", Some("exited 4 times in 10 minutes"), None),
        (
            "starting",
            Some("restarting after signal 9"),
            Some(1_766_599_300_000_000_000_u64),
        ),
        ("running", None, Some(1_766_599_300_000_000_000_u64)),
    ] {
        let mut payload = json!({
            "path": "engine:/",
            "state": state,
            "exits": [{"at": 1_766_599_000_000_000_000_u64, "status": "signal 9"}],
            "next_start_at": next_start_at,
            "can_start": true
        });
        if let Some(c) = cause {
            payload["cause"] = json!(c);
        }
        let eng_view = make_view(payload);
        assert!(engine_is_down(Some(&eng_view)), "state={state}");

        let banner = account_link_banner_with_engine(&account_view, Some(&eng_view))
            .expect("engine down banner");
        assert_eq!(banner.text, "Engine link lost - last known data");
        assert_eq!(banner.tooltip, ENGINE_LINK_LOST_TOOLTIP);
        assert_eq!(banner.tone, BannerTone::Warning);

        let badge = account_link_badge_with_engine(Some(&account_view), Some(&eng_view))
            .expect("engine down badge");
        assert_eq!(badge.text, "Engine link lost");
        assert_eq!(badge.accessible_name, "Account link: Engine link lost");
        assert_eq!(badge.tooltip, ENGINE_LINK_LOST_TOOLTIP);
        assert_eq!(badge.tone, BadgeTone::Warning);

        let summary = build_account_summary_with_engine(None, Some(&account_view), Some(&eng_view));
        assert_eq!(summary.link_state, "Engine link lost");
        assert_eq!(summary.link_connection, "Down");
        assert_eq!(
            summary.banner.as_ref().map(|b| b.text.as_ref()),
            Some("Engine link lost - last known data")
        );
        assert_eq!(
            summary.banner.as_ref().map(|b| b.tooltip.as_str()),
            Some(ENGINE_LINK_LOST_TOOLTIP)
        );
    }
}
