//! The mapping of every documented TickBrew order state, the position cycles and the instrument match.

use egui_charts::{
    model::{OrderSide, OrderStatus, OrderType},
    services::AccountEvent,
};
use tickbrew_client::types::{Order, Position};

use super::*;

const ACCOUNT: &str = "adapter:/ctrader/Fusion/demo/49906084";

fn order(state: &str, commands: &str) -> Order {
    serde_json::from_str(&format!(
        r#"{{"command_id":"c1","path":"{ACCOUNT}","symbol":"EURUSD","side":"buy","order_type":"limit",
        "quantity":"10","price":"1.08","trigger_price":null,"state":"{state}","filled_quantity":"4","avg_px":"1.0801",
        "reason":"venue said no","unknown_reason":"engine_link_lost","commands":[{commands}]}}"#
    ))
    .expect("order json")
}

fn command(op: &str, state: &str) -> String {
    format!(
        r#"{{"command_id":"k1","op":"{op}","state":"{state}","unknown_reason":"deadline_expired","late":false}}"#
    )
}

fn position(
    id: &str,
    ts: u64,
    symbol: &str,
    state: &str,
    side: &str,
    qty: &str,
    avg: &str,
) -> Position {
    serde_json::from_str(&format!(
        r#"{{"position_id":"{id}","path":"{ACCOUNT}","symbol":"{symbol}","state":"{state}","side":"{side}",
        "quantity":"{qty}","avg_px_open":"{avg}","avg_px_close":null,"realized_pnl":"0.00","currency":"USD",
        "ts_opened":{ts},"ts_closed":null,"ts_event":{ts}}}"#
    ))
    .expect("position json")
}

#[test]
fn every_documented_order_state_has_its_class() {
    use Class::*;
    let working = Chart(OrderStatus::Working);
    let cases: Vec<(&str, Class)> = vec![
        ("forwarded", Pending("forwarded".into())),
        ("received", Pending("received".into())),
        ("submitted", working.clone()),
        ("accepted", working.clone()),
        ("triggered", working.clone()),
        ("pending_update", Pending("pending_update".into())),
        ("pending_cancel", Pending("pending_cancel".into())),
        ("partially_filled", working),
        ("filled", Chart(OrderStatus::Filled)),
        ("canceled", Chart(OrderStatus::Cancelled)),
        ("expired", Chart(OrderStatus::Cancelled)),
        (
            "denied",
            Chart(OrderStatus::Rejected("venue said no".into())),
        ),
        (
            "rejected",
            Chart(OrderStatus::Rejected("venue said no".into())),
        ),
        (
            "refused",
            Chart(OrderStatus::Rejected("venue said no".into())),
        ),
        ("unknown", Unknown("unknown (engine_link_lost)".into())),
    ];
    for (state, want) in cases {
        assert_eq!(classify(&order(state, "")), want, "state {state}");
    }
}

#[test]
fn only_settled_working_states_are_ever_working() {
    for state in [
        "forwarded",
        "received",
        "pending_update",
        "pending_cancel",
        "unknown",
        "from_the_future",
        "",
    ] {
        assert!(
            !matches!(
                classify(&order(state, "")),
                Class::Chart(OrderStatus::Working)
            ),
            "{state:?} must not be Working"
        );
    }
}

#[test]
fn a_state_this_client_does_not_know_fails_closed_as_unknown() {
    assert_eq!(
        classify(&order("from_the_future", "")),
        Class::Unknown("unrecognized state \"from_the_future\"".into())
    );
}

#[test]
fn an_in_flight_command_makes_a_working_order_pending() {
    for state in ["forwarded", "received", "pending"] {
        for op in ["cancel", "modify"] {
            assert_eq!(
                classify(&order("accepted", &command(op, state))),
                Class::Pending(format!("accepted ({op} {state})")),
                "{op} {state}"
            );
        }
    }
}

#[test]
fn an_unknown_command_makes_the_order_unknown() {
    assert_eq!(
        classify(&order("accepted", &command("cancel", "unknown"))),
        Class::Unknown("cancel command unknown (deadline_expired)".into())
    );
}

#[test]
fn a_settled_command_leaves_the_order_working() {
    for state in ["applied", "rejected", "refused", "converted", "superseded"] {
        assert_eq!(
            classify(&order("accepted", &command("modify", state))),
            Class::Chart(OrderStatus::Working),
            "command {state}"
        );
    }
}

#[test]
fn a_terminal_order_ignores_a_stale_command() {
    assert_eq!(
        classify(&order("filled", &command("cancel", "forwarded"))),
        Class::Chart(OrderStatus::Filled)
    );
}

#[test]
fn a_working_order_becomes_an_event_and_a_charted_row() {
    let (row, event) = order_view(&order("partially_filled", ""));
    let Some(AccountEvent::Order(o)) = event else {
        panic!("an order event, got {event:?}");
    };
    assert_eq!(o.id.0, "c1");
    assert_eq!(o.status, OrderStatus::Working);
    assert_eq!(o.request.symbol, "EURUSD");
    assert_eq!(o.request.side, OrderSide::Buy);
    assert_eq!(o.request.quantity, 10.0);
    assert_eq!(o.request.order_type, OrderType::Limit(1.08));
    assert_eq!((o.filled, o.fill_price), (4.0, Some(1.0801)));
    assert_eq!(
        (row.mark, row.on_chart, row.label.as_str()),
        (Mark::Plain, true, "partially_filled")
    );
    assert_eq!(
        (row.quantity.as_str(), row.price.as_deref()),
        ("10", Some("1.08"))
    );
}

#[test]
fn an_unknown_or_pending_order_is_never_pushed_and_is_labelled_with_its_state() {
    let (row, event) = order_view(&order("unknown", ""));
    assert!(event.is_none(), "unknown is never pushed");
    assert_eq!(
        (
            row.mark,
            row.on_chart,
            row.state.as_str(),
            row.label.as_str()
        ),
        (
            Mark::Unknown,
            false,
            "unknown",
            "UNKNOWN unknown (engine_link_lost)"
        )
    );
    for (o, label) in [
        (order("forwarded", ""), "PENDING forwarded"),
        (order("pending_cancel", ""), "PENDING pending_cancel"),
        (
            order("accepted", &command("cancel", "forwarded")),
            "PENDING accepted (cancel forwarded)",
        ),
    ] {
        let (row, event) = order_view(&o);
        assert!(event.is_none(), "{label} is never pushed");
        assert_eq!(
            (row.mark, row.on_chart, row.label.as_str()),
            (Mark::Pending, false, label)
        );
    }
}

#[test]
fn a_terminal_order_is_pushed_with_its_status_but_not_charted() {
    let (row, event) = order_view(&order("canceled", ""));
    assert!(matches!(event, Some(AccountEvent::Order(o)) if o.status == OrderStatus::Cancelled));
    assert_eq!((row.mark, row.on_chart), (Mark::Plain, false));
}

#[test]
fn order_types_map_their_prices_and_an_unreadable_price_is_flagged_not_charted() {
    let stop_limit: Order = serde_json::from_str(&format!(
        r#"{{"command_id":"c2","path":"{ACCOUNT}","symbol":"EURUSD","side":"sell","order_type":"stop_limit",
        "quantity":"2","price":"1.07","trigger_price":"1.075","state":"accepted"}}"#
    ))
    .unwrap();
    let (_, event) = order_view(&stop_limit);
    let Some(AccountEvent::Order(o)) = event else {
        panic!("order")
    };
    assert_eq!(
        o.request.order_type,
        OrderType::StopLimit {
            stop: 1.075,
            limit: 1.07
        }
    );
    assert_eq!(o.request.side, OrderSide::Sell);

    let bad: Order = serde_json::from_str(&format!(
        r#"{{"command_id":"c3","path":"{ACCOUNT}","symbol":"EURUSD","side":"buy","order_type":"limit",
        "quantity":"1","price":"abc","state":"accepted"}}"#
    ))
    .unwrap();
    let (row, event) = order_view(&bad);
    assert!(event.is_none());
    assert!(!row.on_chart);
    assert!(row.label.contains("not charted"), "{}", row.label);
}

#[test]
fn the_balance_is_a_read_only_account() {
    let Some(AccountEvent::Account(a)) = account_event("USD", "1000.50") else {
        panic!("account")
    };
    assert_eq!((a.currency.as_str(), a.balance), ("USD", 1000.5));
    assert!(a.capabilities.read_only);
    assert!(account_event("USD", "n/a").is_none());
}

fn positions_of(events: &[AccountEvent]) -> Vec<(String, f64, Option<f64>)> {
    events
        .iter()
        .map(|e| match e {
            AccountEvent::Position(p) => (p.symbol.clone(), p.quantity, p.known_average_price()),
            other => panic!("not a position: {other:?}"),
        })
        .collect()
}

#[test]
fn an_open_cycle_is_a_signed_net_position_and_a_closed_one_flattens_it() {
    let mut book = PositionBook::default();
    let events = book.replace(vec![
        position("P1", 1, "EURUSD", "open", "short", "3", "1.08"),
        position("P2", 2, "GBPUSD", "closed", "long", "1", "1.25"),
    ]);
    assert_eq!(
        positions_of(&events),
        [("EURUSD".to_owned(), -3.0, Some(1.08))]
    );
    assert!(
        book.upsert(position("P1", 1, "EURUSD", "open", "short", "3", "1.08"))
            .is_empty(),
        "no change, no event"
    );
    let events = book.upsert(position("P1", 1, "EURUSD", "closed", "flat", "0", "1.08"));
    assert_eq!(
        positions_of(&events),
        [("EURUSD".to_owned(), 0.0, Some(0.0))]
    );
}

#[test]
fn a_cycle_is_keyed_by_id_and_opening_time() {
    let mut book = PositionBook::default();
    book.replace(vec![position(
        "P1", 1, "EURUSD", "closed", "long", "1", "1.0",
    )]);
    let events = book.upsert(position("P1", 2, "EURUSD", "open", "short", "2", "1.1"));
    assert_eq!(
        positions_of(&events),
        [("EURUSD".to_owned(), -2.0, Some(1.1))]
    );
    assert_eq!(book.rows().len(), 2, "the closed cycle stays listed");
}

#[test]
fn several_open_cycles_of_one_symbol_net_without_an_average_price() {
    let mut book = PositionBook::default();
    let events = book.replace(vec![
        position("H1", 1, "EURUSD", "open", "long", "3", "1.0"),
        position("H2", 2, "EURUSD", "open", "short", "1", "1.1"),
    ]);
    assert_eq!(positions_of(&events), [("EURUSD".to_owned(), 2.0, None)]);
}

#[test]
fn an_unknown_cycle_pushes_nothing_and_invents_no_flat() {
    let mut book = PositionBook::default();
    let events = book.replace(vec![position(
        "P1", 1, "EURUSD", "open", "long", "1", "1.0",
    )]);
    assert_eq!(events.len(), 1);
    let events = book.upsert(position("P1", 1, "EURUSD", "unknown", "long", "1", "1.0"));
    assert!(
        events.is_empty(),
        "no flat for an unknown position: {events:?}"
    );
    let rows = book.rows();
    assert_eq!(
        (rows[0].mark, rows[0].state.as_str()),
        (Mark::Unknown, "unknown")
    );
}

#[test]
fn an_unreadable_open_cycle_pushes_nothing() {
    let mut book = PositionBook::default();
    let events = book.replace(vec![position(
        "P1", 1, "EURUSD", "open", "long", "many", "1.0",
    )]);
    assert!(events.is_empty());
}

#[test]
fn the_instrument_of_a_chart_is_matched_by_account_and_decoded_symbol() {
    let chart = format!("{ACCOUNT}/instruments/cfd/EURUSD");
    assert!(on_instrument(&chart, ACCOUNT, "EURUSD"));
    assert!(!on_instrument(&chart, ACCOUNT, "GBPUSD"));
    assert!(!on_instrument(
        &chart,
        "adapter:/ctrader/Fusion/demo/1",
        "EURUSD"
    ));
    assert!(!on_instrument(
        &format!("{ACCOUNT}9/instruments/cfd/EURUSD"),
        ACCOUNT,
        "EURUSD"
    ));
    let slash = format!("{ACCOUNT}/instruments/crypto/BTC%2FUSD");
    assert!(on_instrument(&slash, ACCOUNT, "BTC/USD"));
    assert!(!on_instrument(
        &format!("{ACCOUNT}/instruments"),
        ACCOUNT,
        "EURUSD"
    ));
}

fn state_of(orders: Vec<Order>, positions: Vec<Position>) -> crate::status::AccountState {
    crate::status::AccountState {
        path: ACCOUNT.into(),
        orders: orders.iter().map(|o| order_view(o).0).collect(),
        positions: positions.iter().map(position_row).collect(),
        ..Default::default()
    }
}

fn feed_view(view: &mut AccountView, o: &Order) {
    if let Some(e) = order_view(o).1 {
        view.apply(e);
    }
}

#[test]
fn the_chart_lines_are_the_working_orders_and_open_positions_of_its_instrument() {
    let chart = format!("{ACCOUNT}/instruments/cfd/EURUSD");
    let mut view = AccountView::new(ACCOUNT);
    let working = order("accepted", "");
    let mut other = order("accepted", "");
    other.command_id = "c2".into();
    other.symbol = "GBPUSD".into();
    let filled = {
        let mut o = order("filled", "");
        o.command_id = "c3".into();
        o
    };
    for o in [&working, &other, &filled] {
        feed_view(&mut view, o);
    }
    let long = position("P1", 1, "EURUSD", "open", "long", "2", "1.08");
    let elsewhere = position("P2", 1, "GBPUSD", "open", "long", "2", "1.25");
    let mut book = PositionBook::default();
    for e in book.replace(vec![long.clone(), elsewhere.clone()]) {
        view.apply(e);
    }
    let state = state_of(vec![working, other, filled], vec![long, elsewhere]);
    let (orders, positions) = view.lines(&chart, &state);
    assert_eq!(
        orders.iter().map(|o| o.id.0.as_str()).collect::<Vec<_>>(),
        ["c1"]
    );
    assert_eq!(
        positions
            .iter()
            .map(|p| (p.symbol.as_str(), p.quantity))
            .collect::<Vec<_>>(),
        [("EURUSD", 2.0)]
    );
}

#[test]
fn a_line_pushed_while_working_is_dropped_once_the_order_is_pending_or_unknown() {
    let chart = format!("{ACCOUNT}/instruments/cfd/EURUSD");
    for later in [
        order("unknown", ""),
        order("pending_cancel", ""),
        order("accepted", &command("cancel", "forwarded")),
        order("accepted", &command("modify", "unknown")),
    ] {
        let mut view = AccountView::new(ACCOUNT);
        let working = order("accepted", "");
        feed_view(&mut view, &working);
        let state = state_of(vec![working.clone()], vec![]);
        assert_eq!(view.lines(&chart, &state).0.len(), 1, "drawn while working");
        // The worker updates the board and pushes no event for the unsettled order: the stale line is filtered.
        feed_view(&mut view, &later);
        let state = state_of(vec![later.clone()], vec![]);
        assert!(view.lines(&chart, &state).0.is_empty(), "{:?}", later.state);
    }
}

#[test]
fn an_unknown_position_is_not_drawn_and_a_flat_one_is_removed() {
    let chart = format!("{ACCOUNT}/instruments/cfd/EURUSD");
    let mut view = AccountView::new(ACCOUNT);
    let mut book = PositionBook::default();
    let open = position("P1", 1, "EURUSD", "open", "long", "1", "1.0");
    for e in book.replace(vec![open.clone()]) {
        view.apply(e);
    }
    assert_eq!(view.lines(&chart, &state_of(vec![], vec![open])).1.len(), 1);
    let unknown = position("P1", 1, "EURUSD", "unknown", "long", "1", "1.0");
    for e in book.upsert(unknown.clone()) {
        view.apply(e);
    }
    assert!(
        view.lines(&chart, &state_of(vec![], vec![unknown]))
            .1
            .is_empty()
    );
    let closed = position("P1", 1, "EURUSD", "closed", "flat", "0", "1.0");
    for e in book.upsert(closed.clone()) {
        view.apply(e);
    }
    assert!(
        view.lines(&chart, &state_of(vec![], vec![closed]))
            .1
            .is_empty()
    );
}

#[test]
fn the_symbol_of_an_instrument_path_is_decoded() {
    assert_eq!(
        instrument_symbol(&format!("{ACCOUNT}/instruments/cfd/EURUSD")).as_deref(),
        Some("EURUSD")
    );
    assert_eq!(
        instrument_symbol(&format!("{ACCOUNT}/instruments/crypto/BTC%2FUSD")).as_deref(),
        Some("BTC/USD")
    );
    assert_eq!(instrument_symbol("nonsense"), None);
}

#[test]
fn a_command_state_outside_the_documented_set_fails_closed_as_unknown() {
    for state in ["from_the_future", ""] {
        assert!(
            matches!(
                classify(&order("accepted", &command("cancel", state))),
                Class::Unknown(_)
            ),
            "command state {state:?}"
        );
    }
}

#[test]
fn an_unrecognized_order_state_is_unknown_even_with_an_in_flight_command() {
    assert_eq!(
        classify(&order("from_the_future", &command("cancel", "forwarded"))),
        Class::Unknown("unrecognized state \"from_the_future\"".into())
    );
}

#[test]
fn an_order_whose_price_became_unreadable_is_not_drawn() {
    let chart = format!("{ACCOUNT}/instruments/cfd/EURUSD");
    let mut view = AccountView::new(ACCOUNT);
    let working = order("accepted", "");
    feed_view(&mut view, &working);
    let mut bad = working.clone();
    bad.price = Some("abc".into());
    // No event for the unreadable update; the board row is plain but not charted.
    feed_view(&mut view, &bad);
    assert!(
        view.lines(&chart, &state_of(vec![bad], vec![]))
            .0
            .is_empty()
    );
}

#[test]
fn an_order_missing_from_the_board_is_not_drawn() {
    let chart = format!("{ACCOUNT}/instruments/cfd/EURUSD");
    let mut view = AccountView::new(ACCOUNT);
    feed_view(&mut view, &order("accepted", ""));
    // A later snapshot left the order out.
    assert!(view.lines(&chart, &state_of(vec![], vec![])).0.is_empty());
}

#[test]
fn a_terminal_order_not_yet_drained_is_not_drawn() {
    let chart = format!("{ACCOUNT}/instruments/cfd/EURUSD");
    let mut view = AccountView::new(ACCOUNT);
    feed_view(&mut view, &order("accepted", ""));
    // The board already has the order unknown then filled; the view still holds the working event.
    for later in [order("unknown", ""), order("filled", "")] {
        assert!(
            view.lines(&chart, &state_of(vec![later], vec![]))
                .0
                .is_empty()
        );
    }
}

#[test]
fn an_open_cycle_that_became_unreadable_is_unknown_and_its_line_dropped() {
    let chart = format!("{ACCOUNT}/instruments/cfd/EURUSD");
    let mut view = AccountView::new(ACCOUNT);
    let mut book = PositionBook::default();
    let open = position("P1", 1, "EURUSD", "open", "long", "1", "1.08");
    for e in book.replace(vec![open.clone()]) {
        view.apply(e);
    }
    let bad = position("P1", 1, "EURUSD", "open", "long", "many", "1.08");
    for e in book.upsert(bad.clone()) {
        view.apply(e);
    }
    assert_eq!(position_row(&bad).mark, Mark::Unknown);
    assert!(
        view.lines(&chart, &state_of(vec![], vec![bad]))
            .1
            .is_empty()
    );
}

#[test]
fn open_cycles_net_exactly_without_a_float_residue() {
    let mut book = PositionBook::default();
    let events = book.replace(vec![
        position("A", 1, "EURUSD", "open", "long", "0.1", "1.0"),
        position("B", 2, "EURUSD", "open", "long", "0.2", "1.0"),
        position("C", 3, "EURUSD", "open", "short", "0.3", "1.0"),
    ]);
    assert!(
        events.is_empty(),
        "net is flat, nothing was pushed: {events:?}"
    );
    // And a real net of 0.3 - 0.1 - 0.2 + 1 is exactly 1.
    let events = book.replace(vec![
        position("A", 1, "EURUSD", "open", "long", "0.1", "1.0"),
        position("B", 2, "EURUSD", "open", "long", "0.2", "1.0"),
        position("C", 3, "EURUSD", "open", "short", "0.3", "1.0"),
        position("D", 4, "EURUSD", "open", "long", "1", "1.0"),
    ]);
    assert_eq!(positions_of(&events), [("EURUSD".to_owned(), 1.0, None)]);
}

#[test]
fn a_quantity_sum_that_overflows_makes_the_symbol_unknown() {
    // Two Long cycles whose exact sum does not fit in 1e-18 units.
    let big = "100000000000000000000";
    let mut book = PositionBook::default();
    let events = book.replace(vec![
        position("P1", 1, "EURUSD", "open", "long", big, "1.0"),
        position("P2", 2, "EURUSD", "open", "long", big, "1.0"),
    ]);
    assert!(events.is_empty(), "no flat and no wrapped quantity");
    // A Long 1e25 against a Short 2e25 does not fit either (an exponent goes through f64).
    let mut book = PositionBook::default();
    let events = book.replace(vec![
        position("P1", 1, "EURUSD", "open", "long", "1e25", "1.0"),
        position("P2", 2, "EURUSD", "open", "short", "2e25", "1.0"),
    ]);
    assert!(events.is_empty(), "no flat and no wrapped quantity");
}
