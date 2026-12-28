#![cfg(feature = "snapshots")]

use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use egui::vec2;
use egui_kittest::{Harness, kittest::Queryable};
use jiff::{civil::date, tz::TimeZone};
use serde_json::json;
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    clx::Target,
    config::{CliConfig, DEFAULT_SERVER},
    rules::OrderFilter,
    state::{AccountOption, Action, AppState, ConnectionState, LiveData},
    theme::ThemeMode,
};
use tickbrew_client_core::{
    AccountStore, AccountStream, ClientError, CloseResult, EngineStore, IncompleteAccount,
    PanicCloseOutcome, PanicCloseReport, QuoteStore, WatchEvent, WorkspaceOp, types::Instruments,
};

const ACC: &str = "adapter:/cTrader/Fusion%20Markets/demo/49906084";

/// About 120 one minute bars before `end`, with a short hole and a conflated quote.
fn history(store: &mut QuoteStore, path: &str, end: u64) {
    const SEC: u64 = 1_000_000_000;
    let mut seed = 7_u64;
    let mut random = move |bound: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % bound
    };
    let mut price = 108_450_i64;
    for minute in 0..124 {
        let start = end - (124 - minute) * 60 * SEC;
        if (70..74).contains(&minute) {
            continue;
        }
        for second in [1, 12, 25, 40, 55] {
            // A walk pulled back towards the last quote of the watchlist.
            price += random(21) as i64 - 10 + (108_512 - price).signum() * i64::from(minute > 100);
            store.apply(WatchEvent::Message(json!({
                "type": "quote",
                "path": path,
                "bid": format!("{:.5}", price as f64 / 100_000.0),
                "ask": "1.1",
                "conflated": if (minute, second) == (96, 25) { 3 } else { 1 },
                "ts_event": start + second * SEC
            })));
        }
    }
}

fn populated_app(mode: ThemeMode, link_lost: bool) -> TickBrewApp {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let mut state = AppState::from_workspace_file(
        ws_path,
        CliConfig {
            server: DEFAULT_SERVER.to_owned(),
            token: Some("snapshot-token".to_owned()),
            workspace_path: None,
            help: false,
        },
    );
    state.theme_mode = mode;
    state.show_connect_form = false;
    state.clock_override = Some((TimeZone::UTC, date(2025, 12, 24)));
    state.connection = ConnectionState::Connected {
        server: DEFAULT_SERVER.to_owned(),
        user: "trader".to_owned(),
    };
    state.accounts = vec![
        AccountOption {
            path: ACC.to_owned(),
            title: "49906084".to_owned(),
            broker: Some("Fusion Markets".to_owned()),
            environment: Some("demo".to_owned()),
            currency: Some("USD".to_owned()),
        },
        AccountOption {
            path: "adapter:/sim/TickBrew/sim/SIM-001".to_owned(),
            title: "SIM-001".to_owned(),
            broker: Some("TickBrew".to_owned()),
            environment: Some("sim".to_owned()),
            currency: Some("USD".to_owned()),
        },
    ];
    state.selected_account = Some(ACC.to_owned());

    let eur_path = format!("{ACC}/instruments/cfd/EURUSD");
    let _ = state.workspace.apply(&[WorkspaceOp::Bind {
        group: Some("A".to_owned()),
        view: None,
        instrument: Some(eur_path.clone()),
    }]);

    let ts_today = 1_766_599_200_000_000_000_u64; // 2025-12-24 18:00:00 UTC
    let ts_yesterday = ts_today - 86_400_000_000_000;

    let mut store = AccountStore::new(ACC);
    let inst_specs = [
        (
            "EURUSD",
            "Euro vs US Dollar",
            5,
            "0.00001",
            "1.08512",
            "1.08524",
        ),
        (
            "GBPUSD",
            "British Pound vs US Dollar",
            5,
            "0.00001",
            "1.26430",
            "1.26452",
        ),
        (
            "USDJPY",
            "US Dollar vs Japanese Yen",
            3,
            "0.001",
            "157.184",
            "157.202",
        ),
        (
            "XAUUSD",
            "Gold Spot vs US Dollar",
            2,
            "0.01",
            "2642.40",
            "2642.85",
        ),
        (
            "US500",
            "S&P 500 Index CFD",
            2,
            "0.25",
            "6014.50",
            "6015.00",
        ),
        (
            "USTEC",
            "Nasdaq 100 Index CFD",
            2,
            "0.25",
            "21488.25",
            "21489.50",
        ),
        (
            "BTCUSD",
            "Bitcoin vs US Dollar",
            2,
            "0.01",
            "98420.00",
            "98445.00",
        ),
        (
            "AUDUSD",
            "Australian Dollar vs US Dollar",
            5,
            "0.00001",
            "0.62418",
            "0.62433",
        ),
    ];

    let instruments_json: Vec<serde_json::Value> = inst_specs
        .iter()
        .map(|(sym, desc, prec, tick, _, _)| {
            json!({
                "path": format!("{ACC}/instruments/cfd/{sym}"),
                "symbol": sym,
                "kind": "cfd",
                "description": desc,
                "quote_currency": "USD",
                "price_precision": prec,
                "tick_size": tick,
                "size_increment": "1"
            })
        })
        .collect();
    let instruments: Instruments =
        serde_json::from_value(json!({ "instruments": instruments_json })).unwrap();
    store.apply_instruments(Ok(instruments));

    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(json!({
            "type": "balance",
            "path": ACC,
            "currency": "USD",
            "balance": "124850.45",
            "ts_event": ts_today
        })),
    );
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": ACC,
            "state": "current",
            "connected": true,
            "ts_event": ts_today
        })),
    );

    // 4 positions (open tickbrew, open external with unrealized PnL, virtual mixed, unknown).
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "positions": [
                {
                    "position_id": "P-101",
                    "path": ACC,
                    "symbol": "EURUSD",
                    "state": "open",
                    "side": "long",
                    "quantity": "25000",
                    "avg_px_open": "1.08420",
                    "unrealized_pnl": "230.00",
                    "realized_pnl": "0.00",
                    "currency": "USD",
                    "owner": "tickbrew",
                    "ts_opened": ts_today + 300_000_000_000,
                    "ts_event": ts_today + 300_000_000_000
                },
                {
                    "position_id": "P-102",
                    "path": ACC,
                    "symbol": "GBPUSD",
                    "state": "open",
                    "side": "short",
                    "quantity": "15000",
                    "avg_px_open": "1.26210",
                    "realized_pnl": "-18.50",
                    "currency": "USD",
                    "owner": "external",
                    "ts_opened": ts_today + 120_000_000_000,
                    "ts_event": ts_today + 120_000_000_000
                },
                {
                    "virtual": true,
                    "position_id": "virtual-XAUUSD",
                    "path": ACC,
                    "symbol": "XAUUSD",
                    "state": "mixed",
                    "side": "",
                    "quantity": "3",
                    "avg_px_open": "2638.20",
                    "unrealized_pnl": "142.80",
                    "realized_pnl": "64.00",
                    "currency": "USD",
                    "position_ids": ["P-201", "P-202"],
                    "owners": {"P-201": "tickbrew", "P-202": "external"},
                    "unknown": false,
                    "sides": {
                        "long": {"quantity": "4", "avg_px_open": "2637.50", "position_ids": ["P-201"]},
                        "short": {"quantity": "1", "avg_px_open": "2641.00", "position_ids": ["P-202"]}
                    },
                    "ts_opened": ts_yesterday,
                    "ts_event": ts_today
                },
                {
                    "position_id": "P-104",
                    "path": ACC,
                    "symbol": "US500",
                    "state": "unknown",
                    "side": "long",
                    "quantity": "2",
                    "avg_px_open": "6012.00",
                    "realized_pnl": "0.00",
                    "currency": "USD",
                    "owner": "unknown",
                    "ts_opened": ts_today + 60_000_000_000,
                    "ts_event": ts_today + 60_000_000_000
                }
            ]
        })),
    );

    // 6 orders (5 TickBrew + 1 External) covering Local, Local inactive, Pending, Unknown, External.
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "orders": [
                {
                    "command_id": "O-1",
                    "path": ACC,
                    "symbol": "EURUSD",
                    "side": "buy",
                    "order_type": "limit",
                    "quantity": "10000",
                    "filled_quantity": "0",
                    "price": "1.08350",
                    "state": "accepted",
                    "custody": "venue",
                    "history": [{"state": "accepted", "ts_event": ts_today + 500_000_000_000}]
                },
                {
                    "command_id": "O-2",
                    "path": ACC,
                    "symbol": "XAUUSD",
                    "side": "sell",
                    "order_type": "stop_limit",
                    "quantity": "2",
                    "filled_quantity": "0",
                    "price": "2634.50",
                    "trigger_price": "2635.00",
                    "state": "emulated",
                    "custody": "local",
                    "commands": [{"command_id": "C-2", "op": "modify", "state": "pending"}],
                    "history": [{"state": "emulated", "ts_event": ts_today + 420_000_000_000}]
                },
                {
                    "command_id": "O-3",
                    "path": ACC,
                    "symbol": "USDJPY",
                    "side": "buy",
                    "order_type": "stop",
                    "quantity": "15000",
                    "filled_quantity": "0",
                    "trigger_price": "157.500",
                    "state": "emulated",
                    "custody": "local_inactive",
                    "history": [{"state": "emulated", "ts_event": ts_today + 340_000_000_000}]
                },
                {
                    "command_id": "O-4",
                    "path": ACC,
                    "symbol": "USTEC",
                    "side": "sell",
                    "order_type": "limit",
                    "quantity": "1",
                    "filled_quantity": "0",
                    "price": "21520.00",
                    "state": "unknown",
                    "unknown_reason": "deadline_expired",
                    "custody": "venue",
                    "history": [{"state": "forwarded", "ts_gateway": ts_today + 240_000_000_000}]
                },
                {
                    "command_id": "O-6",
                    "path": ACC,
                    "symbol": "EURUSD",
                    "side": "sell",
                    "order_type": "limit",
                    "quantity": "5000",
                    "filled_quantity": "0",
                    "price": "1.08590",
                    "state": "unknown",
                    "unknown_reason": "deadline_expired",
                    "custody": "venue",
                    "history": [{"state": "forwarded", "ts_gateway": ts_today + 200_000_000_000}]
                },
                {
                    "command_id": "O-5",
                    "path": ACC,
                    "symbol": "BTCUSD",
                    "side": "buy",
                    "order_type": "limit",
                    "quantity": "0.5",
                    "filled_quantity": "0",
                    "price": "98100.00",
                    "state": "rejected",
                    "reason": "insufficient free margin",
                    "custody": "venue",
                    "history": [{"state": "rejected", "ts_event": ts_yesterday + 3600_000_000_000}]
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
                    "path": ACC,
                    "symbol": "GBPUSD",
                    "order_id": "EXT-77",
                    "owner": "external",
                    "side": "buy",
                    "order_type": "limit",
                    "quantity": "10000",
                    "filled_qty": "2500",
                    "price": "1.26100",
                    "state": "partially_filled",
                    "ts_event": ts_today + 390_000_000_000
                }
            ]
        })),
    );

    let mut quotes = BTreeMap::new();
    let mut bars = BTreeMap::new();
    for (sym, _, _, _, bid, ask) in inst_specs {
        let path = format!("{ACC}/instruments/cfd/{sym}");
        let mut qstore = QuoteStore::new(&format!("{path}/quotes"));
        if sym == "EURUSD" {
            history(&mut qstore, &path, ts_today);
        }
        qstore.apply(WatchEvent::Message(json!({
            "type": "quote",
            "path": path,
            "bid": bid,
            "ask": ask,
            "ts_event": ts_today
        })));
        if link_lost {
            qstore.apply(WatchEvent::Resyncing {
                cause: ClientError::ServerClosed,
                wait: Duration::from_secs(1),
            });
        }
        bars.insert(path.clone(), qstore.bars(60_000_000_000));
        quotes.insert(path, qstore.view());
    }

    if link_lost {
        let lost = || WatchEvent::Resyncing {
            cause: ClientError::ServerClosed,
            wait: Duration::from_secs(1),
        };
        store.apply(AccountStream::Orders, lost());
        store.apply(AccountStream::ExternalOrders, lost());
        store.apply(AccountStream::Positions, lost());
        store.apply(AccountStream::Balance, lost());
        store.apply(AccountStream::Link, lost());
        store.apply_instruments_event(lost());
    }

    state.order_filter = OrderFilter::All;
    state.set_live_data(LiveData {
        account_path: Some(ACC.to_owned()),
        account_view: Some(store.view()),
        quotes,
        bars,
    });

    let mut app = TickBrewApp::with_state(state);
    app.dispatch(Action::SetTheme(mode));
    app
}

fn render_to(app: TickBrewApp, click_tab: Option<&str>, path: PathBuf) -> Vec<u8> {
    let mut harness = Harness::builder()
        .with_size(vec2(1440.0, 900.0))
        .build_ui_state(
            |ui, app| {
                app.render_ui(ui);
            },
            app,
        );
    harness.run();
    if let Some(tab) = click_tab {
        harness.get_by_label(tab).click();
        harness.hover_at(egui::pos2(0.0, 0.0));
        harness.run();
    }
    let img = harness.render().expect("render snapshot");
    assert_eq!(img.dimensions(), (1440, 900));
    img.save(&path).expect("write snapshot png");
    img.into_raw()
}

#[test]
fn window_snapshots_dark_light_orders_and_link_lost_1440x900() {
    let snapshot_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/snapshots");
    std::fs::create_dir_all(&snapshot_dir).expect("create snapshots dir");

    let dark_pos = render_to(
        populated_app(ThemeMode::Dark, false),
        None,
        snapshot_dir.join("window_dark.png"),
    );
    let light_pos = render_to(
        populated_app(ThemeMode::Light, false),
        None,
        snapshot_dir.join("window_light.png"),
    );
    let dark_orders = render_to(
        populated_app(ThemeMode::Dark, false),
        Some("Orders"),
        snapshot_dir.join("window_orders_dark.png"),
    );
    let light_orders = render_to(
        populated_app(ThemeMode::Light, false),
        Some("Orders"),
        snapshot_dir.join("window_orders_light.png"),
    );
    let link_lost = render_to(
        populated_app(ThemeMode::Dark, true),
        Some("Orders"),
        snapshot_dir.join("window_link_lost.png"),
    );
    let _account = render_to(
        populated_app(ThemeMode::Dark, false),
        Some("Account"),
        snapshot_dir.join("window_account_dark.png"),
    );

    assert_ne!(dark_pos, light_pos);
    assert_ne!(dark_orders, light_orders);
    assert_ne!(dark_orders, link_lost);
}

/// An answer with one row of each kind of outcome that `done` or `unknown` can hold.
fn answer(unknown: bool) -> PanicCloseOutcome {
    let row = |target: &str, target_id: &str, symbol: &str, outcome: &str, reason: Option<&str>| {
        CloseResult {
            account: ACC.to_owned(),
            target: target.to_owned(),
            target_id: target_id.to_owned(),
            symbol: symbol.to_owned(),
            outcome: outcome.to_owned(),
            reason: reason.map(str::to_owned),
            ..CloseResult::default()
        }
    };
    let mut results = vec![
        row("order", "O-20251224-0001", "EURUSD", "canceled", None),
        row("order", "O-20251224-0002", "XAUUSD", "canceled", None),
        row("position", "483920117", "EURUSD", "closed", None),
    ];
    results.push(if unknown {
        row(
            "position",
            "483920151",
            "XAUUSD",
            "unknown",
            Some("no terminal answer by the deadline; nothing was resent"),
        )
    } else {
        row("position", "483920151", "XAUUSD", "closed", None)
    });
    PanicCloseOutcome::Answered(PanicCloseReport {
        command_id: "3f6c1f2e-8a4b-4d7e-9b0a-5c2d1e4f7a90".to_owned(),
        accounts: vec![ACC.to_owned()],
        complete: !unknown,
        reason: unknown.then(|| "accounts not checked: 49906084".to_owned()),
        results,
        incomplete_accounts: if unknown {
            vec![IncompleteAccount {
                account: ACC.to_owned(),
                reason: "catching_up".to_owned(),
            }]
        } else {
            Vec::new()
        },
    })
}

#[test]
fn panic_close_snapshots_confirmation_done_and_unknown_1440x900() {
    let snapshot_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/snapshots");
    let target = || Target {
        server: DEFAULT_SERVER.to_owned(),
        user: "trader".to_owned(),
        account: ACC.to_owned(),
        title: "49906084".to_owned(),
        session: 0,
    };
    let mut images = Vec::new();
    for (mode, suffix) in [(ThemeMode::Dark, "dark"), (ThemeMode::Light, "light")] {
        images.push(render_to(
            populated_app(mode, false),
            Some("Panic close 49906084"),
            snapshot_dir.join(format!("clx_confirm_{suffix}.png")),
        ));
        for (name, unknown) in [("done", false), ("unknown", true)] {
            let mut app = populated_app(mode, false);
            app.clx_mut().show_result(target(), answer(unknown));
            images.push(render_to(
                app,
                None,
                snapshot_dir.join(format!("clx_{name}_{suffix}.png")),
            ));
        }
    }
    // Without an account the button is an outline: there, and plainly not usable.
    for (mode, suffix) in [(ThemeMode::Dark, "dark"), (ThemeMode::Light, "light")] {
        let mut app = populated_app(mode, false);
        app.state_mut().connection = ConnectionState::Disconnected;
        app.state_mut().selected_account = None;
        images.push(render_to(
            app,
            None,
            snapshot_dir.join(format!("clx_no_account_{suffix}.png")),
        ));
    }
    for (n, image) in images.iter().enumerate() {
        assert!(images[n + 1..].iter().all(|other| other != image));
    }
}

#[test]
fn engine_stopped_with_start_button_snapshots_1440x900() {
    let snapshot_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/snapshots");
    std::fs::create_dir_all(&snapshot_dir).expect("create snapshots dir");

    let mut engine_store = EngineStore::new();
    engine_store.apply(WatchEvent::Message(json!({
        "path": "engine:/",
        "state": "stopped",
        "cause": "engine exited 4 times within 10 minutes",
        "exits": [
            {"at": 1_766_599_000_000_000_000u64, "status": "signal 9"}
        ],
        "next_start_at": null,
        "can_start": true
    })));
    let engine_view = engine_store.view();

    let mut images = Vec::new();
    for (mode, suffix) in [(ThemeMode::Dark, "dark"), (ThemeMode::Light, "light")] {
        let mut app = populated_app(mode, false);
        app.state_mut().engine_view = Some(engine_view.clone());
        images.push(render_to(
            app,
            None,
            snapshot_dir.join(format!("engine_stopped_{suffix}.png")),
        ));
    }
    assert_ne!(images[0], images[1]);
}
