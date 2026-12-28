//! Time bars of the quote store, through its public interface.

use std::{str::FromStr, sync::Arc, time::Duration};

use rust_decimal::Decimal;
use serde_json::json;
use tickbrew_client_core::{BASE_BAR_LIMIT, Bar, ClientError, QuoteStore, WatchEvent};

const PATH: &str = "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN/quotes";
const SEC: u64 = 1_000_000_000;
const MIN: u64 = 60 * SEC;
/// 2025-12-24 18:00:00 UTC, aligned to the day's 4h grid offset of 2h.
const T0: u64 = 1_766_599_200 * SEC;

fn store() -> QuoteStore {
    QuoteStore::new(PATH)
}

fn quote_with(store: &mut QuoteStore, bid: &str, ts: u64, conflated: u64) {
    store.apply(WatchEvent::Message(json!({
        "type": "quote", "path": PATH, "bid": bid, "ask": "999999",
        "ts_event": ts, "conflated": conflated
    })));
}

fn quote(store: &mut QuoteStore, bid: &str, ts: u64) {
    quote_with(store, bid, ts, 1);
}

fn lose_link(store: &mut QuoteStore) {
    store.apply(WatchEvent::Resyncing {
        cause: ClientError::ServerClosed,
        wait: Duration::from_secs(1),
    });
}

fn d(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap()
}

fn bar(start: u64, ohlc: [&str; 4], partial: bool) -> Bar {
    Bar {
        start_ns: start,
        open: d(ohlc[0]),
        high: d(ohlc[1]),
        low: d(ohlc[2]),
        close: d(ohlc[3]),
        partial,
    }
}

fn bars(store: &mut QuoteStore, interval: u64) -> Vec<Bar> {
    store.bars(interval).bars.to_vec()
}

#[test]
fn bars_keep_the_exact_decimals_of_the_wire_and_align_to_utc_to_the_nanosecond() {
    let mut s = store();
    quote(&mut s, "1.085120", T0 + 1);
    quote(&mut s, "1.085190", T0 + 30 * SEC);
    quote(&mut s, "1.085010", T0 + MIN - 1);
    quote(&mut s, "1.085050", T0 + MIN);

    let view = s.bars(MIN);
    assert_eq!(view.price_side, "bid");
    assert_eq!(view.since_ns, Some(T0 + 1));
    assert_eq!(view.interval_ns, MIN);
    assert_eq!(
        view.bars.to_vec(),
        vec![
            bar(T0, ["1.085120", "1.085190", "1.085010", "1.085010"], true),
            bar(T0 + MIN, ["1.085050"; 4], false),
        ]
    );
    assert_eq!(view.bars[0].high.to_string(), "1.085190");

    // 18:00 UTC sits two hours into the 16:00 bar of four hours and in the day's bar.
    assert_eq!(bars(&mut s, 240 * MIN)[0].start_ns, T0 - 120 * MIN);
    assert_eq!(bars(&mut s, 1440 * MIN)[0].start_ns, T0 - 18 * 60 * MIN);
}

#[test]
fn every_aggregation_equals_the_bars_built_directly_from_the_same_quotes() {
    let intervals = [SEC, MIN, 5 * MIN, 15 * MIN, 60 * MIN, 240 * MIN, 1440 * MIN];
    let mut s = store();
    // Some intervals are asked for before the quotes arrive and others after: both must agree.
    for interval in &intervals[..3] {
        assert!(s.bars(*interval).bars.is_empty());
    }
    let mut seed = 0x5eed_u64;
    let mut random = move |bound: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % bound
    };
    let mut quotes = Vec::new();
    let mut ts = T0 + 123;
    for _ in 0..3_000 {
        ts += 1 + random(40 * SEC);
        let bid = format!("{}.{:05}", 1 + random(3), random(100_000));
        quote(&mut s, &bid, ts);
        quotes.push((ts, d(&bid)));
    }
    for interval in intervals {
        let mut direct: Vec<Bar> = Vec::new();
        for &(ts, price) in &quotes {
            let start = ts - ts % interval;
            match direct.last_mut() {
                Some(last) if last.start_ns == start => {
                    last.high = last.high.max(price);
                    last.low = last.low.min(price);
                    last.close = price;
                }
                _ => direct.push(Bar {
                    start_ns: start,
                    open: price,
                    high: price,
                    low: price,
                    close: price,
                    partial: direct.is_empty(),
                }),
            }
        }
        assert_eq!(bars(&mut s, interval), direct, "interval {interval}");
    }
}

#[test]
fn late_repeated_conflated_and_unreadable_quotes() {
    let mut s = store();
    quote(&mut s, "100", T0);
    quote(&mut s, "101", T0 + 2 * MIN);

    // Older than the last base bar: counted, never reopens nor reorders.
    quote(&mut s, "500", T0 + MIN);
    quote(&mut s, "1", T0);
    let view = s.bars(MIN);
    assert_eq!(view.late, 2);
    assert_eq!(
        view.bars.to_vec(),
        vec![
            bar(T0, ["100"; 4], true),
            bar(T0 + 2 * MIN, ["101"; 4], false)
        ]
    );

    // The same quote again changes nothing, not even the shared bars.
    let before = s.bars(MIN);
    quote_with(&mut s, "101", T0 + 2 * MIN, 5);
    let after = s.bars(MIN);
    assert!(Arc::ptr_eq(&before.bars, &after.bars));
    assert_eq!(after.late, 2);

    // Unreadable prices are counted and enter no bar.
    quote(&mut s, "n/a", T0 + 3 * MIN);
    let view = s.bars(MIN);
    assert_eq!((view.unreadable, view.bars.len()), (1, 2));

    // A conflated quote marks its bar, and only that one.
    quote(&mut s, "102", T0 + 4 * MIN);
    quote_with(&mut s, "103", T0 + 5 * MIN, 2);
    let view = s.bars(MIN);
    assert_eq!(
        view.bars.iter().map(|b| b.partial).collect::<Vec<_>>(),
        vec![true, false, false, true]
    );
}

#[test]
fn a_quote_older_than_the_last_accepted_one_is_late_even_in_the_same_second() {
    let mut s = store();
    quote(&mut s, "101", T0 + 2 * MIN);
    quote(&mut s, "100.5", T0 + 2 * MIN + 5);
    quote(&mut s, "90", T0 + 2 * MIN + 1);
    let view = s.bars(MIN);
    assert_eq!(view.late, 1);
    assert_eq!(
        view.bars.to_vec(),
        vec![bar(T0 + 2 * MIN, ["101", "101", "100.5", "100.5"], true)]
    );
    // The last accepted quote did not move back: the same one again is still a repeat, not a late one.
    quote(&mut s, "100.5", T0 + 2 * MIN + 5);
    assert_eq!(s.bars(MIN).late, 1);

    // The same instant with another price is accepted, in arrival order.
    quote(&mut s, "100.6", T0 + 2 * MIN + 5);
    quote(&mut s, "100.4", T0 + 2 * MIN + 5);
    let view = s.bars(MIN);
    assert_eq!(view.late, 1);
    assert_eq!(
        view.bars.to_vec(),
        vec![bar(T0 + 2 * MIN, ["101", "101", "100.4", "100.4"], true)]
    );
}

#[test]
fn a_lost_link_leaves_a_hole_and_marks_the_bars_around_it() {
    let mut s = store();
    for minute in 0..3 {
        quote(&mut s, "100", T0 + minute * MIN);
    }
    let _ = s.bars(MIN);
    lose_link(&mut s);
    // The first message after the reconnection repeats the last quote.
    quote(&mut s, "100", T0 + 2 * MIN);
    quote(&mut s, "101", T0 + 10 * MIN);
    quote(&mut s, "102", T0 + 11 * MIN);

    let got: Vec<(u64, bool)> = bars(&mut s, MIN)
        .iter()
        .map(|b| ((b.start_ns - T0) / MIN, b.partial))
        .collect();
    assert_eq!(
        got,
        vec![(0, true), (1, false), (2, true), (10, true), (11, false)]
    );
    // An interval first asked for afterwards carries the same marks.
    assert_eq!(
        bars(&mut s, 5 * MIN)
            .iter()
            .map(|b| b.partial)
            .collect::<Vec<_>>(),
        vec![true, true]
    );
}

#[test]
fn a_high_between_two_reads_is_there_and_only_the_last_bar_changes() {
    let mut s = store();
    quote(&mut s, "100", T0);
    quote(&mut s, "100", T0 + MIN);
    let first = s.bars(MIN);
    assert!(Arc::ptr_eq(&first.bars, &s.bars(MIN).bars));

    quote(&mut s, "150", T0 + MIN + SEC);
    quote(&mut s, "50", T0 + MIN + 2 * SEC);
    quote(&mut s, "101", T0 + MIN + 3 * SEC);
    let second = s.bars(MIN);
    assert_eq!(second.bars[0], first.bars[0]);
    assert_eq!(
        second.bars[1],
        bar(T0 + MIN, ["100", "150", "50", "101"], false)
    );
    // The earlier view keeps what it showed.
    assert_eq!(first.bars[1].high, d("100"));
}

#[test]
fn only_the_last_24_hours_that_had_quotes_are_kept() {
    let mut s = store();
    let limit = BASE_BAR_LIMIT as u64;
    assert_eq!(limit, 24 * 60 * 60);
    quote(&mut s, "900", T0);
    let _ = s.bars(60 * MIN);
    for second in 1..limit {
        quote(&mut s, "100", T0 + second * SEC);
    }
    assert_eq!(s.bars(SEC).bars.len(), BASE_BAR_LIMIT);
    assert_eq!(s.bars(60 * MIN).bars[0].high, d("900"));

    // A day later: the oldest second leaves, a gap without quotes does not count against the bound.
    quote(&mut s, "100", T0 + 3 * limit * SEC);
    let view = s.bars(SEC);
    assert_eq!(view.bars.len(), BASE_BAR_LIMIT);
    assert_eq!(view.since_ns, Some(T0 + SEC));
    assert!(view.bars[0].partial);
    // The hour that lost its first second keeps what it had and says it is partial.
    let hours = s.bars(60 * MIN);
    assert_eq!(hours.bars[0], bar(T0, ["900", "900", "100", "100"], true));
    assert_eq!(hours.bars.len(), 25);
}

#[test]
fn an_aggregated_bar_leaves_with_its_last_base_bar_even_when_nobody_views_it() {
    let mut s = store();
    let limit = BASE_BAR_LIMIT as u64;
    quote(&mut s, "900", T0);
    let _ = s.bars(MIN);
    for second in 1..limit {
        quote(&mut s, "100", T0 + second * SEC);
    }
    // One minute later the first minute has lost every base bar and is gone, the second is the first now.
    for second in limit..limit + 60 {
        quote(&mut s, "100", T0 + second * SEC);
    }
    let view = s.bars(MIN);
    assert_eq!(view.bars.len(), 24 * 60);
    assert_eq!(view.bars[0], bar(T0 + MIN, ["100"; 4], true));
    assert_eq!(view.since_ns, Some(T0 + 60 * SEC));
    // A view first asked for afterwards is built from the base bars left.
    let five = s.bars(5 * MIN);
    assert_eq!(five.bars[0], bar(T0, ["100"; 4], true));
    assert_eq!(five.bars.len(), 24 * 12 + 1);
}

#[test]
fn an_interval_that_is_not_a_whole_number_of_seconds_is_rounded_down_to_the_base() {
    let mut s = store();
    let odd = 2 * SEC + SEC / 2;
    assert!(s.bars(odd).bars.is_empty());
    quote(&mut s, "100", T0 + 1);
    quote(&mut s, "101", T0 + SEC + 500_000_000);
    quote(&mut s, "99", T0 + 2 * SEC + 700_000_000);
    quote(&mut s, "102", T0 + 4 * SEC + 300_000_000);
    let view = s.bars(odd);
    assert_eq!(view.interval_ns, 2 * SEC);
    assert_eq!(view.bars.to_vec(), bars(&mut s, 2 * SEC));
    assert_eq!(
        view.bars.to_vec(),
        vec![
            bar(T0, ["100", "101", "100", "101"], true),
            bar(T0 + 2 * SEC, ["99"; 4], false),
            bar(T0 + 4 * SEC, ["102"; 4], false),
        ]
    );
    assert_eq!(s.bars(SEC / 2).interval_ns, SEC);
    assert_eq!(s.bars(0).interval_ns, SEC);
}

#[test]
fn a_rename_keeps_the_bars_and_a_revoked_or_removed_stream_drops_them() {
    for end in [WatchEvent::Forbidden, WatchEvent::Removed] {
        let mut s = store();
        quote(&mut s, "100", T0);
        s.apply(WatchEvent::Renamed {
            from: PATH.to_owned(),
            to: format!("{PATH}-renamed"),
        });
        assert_eq!(s.bars(MIN).bars.len(), 1);
        s.apply(end);
        let view = s.bars(MIN);
        assert!(view.bars.is_empty());
        assert_eq!(view.since_ns, None);
    }
}

#[test]
fn engine_link_lost_leaves_a_gap_without_closing_the_quote_watch() {
    let mut s = store();
    for minute in 0..3 {
        quote(&mut s, "100", T0 + minute * MIN);
    }
    let _ = s.bars(MIN);
    assert!(s.view().status.is_current());

    // Only the engine link is lost: the quote watch stays open (status stays Current),
    // yet the bar store records a gap so no candle is invented and both sides are partial.
    assert!(s.link_lost());
    assert!(
        !s.link_lost(),
        "repeated signal while gap is open is a no-op"
    );
    assert!(s.view().status.is_current());

    // A duplicate of the last quote does not clear the gap.
    quote(&mut s, "100", T0 + 2 * MIN);
    quote(&mut s, "101", T0 + 10 * MIN);
    quote(&mut s, "102", T0 + 11 * MIN);

    let got: Vec<(u64, bool)> = bars(&mut s, MIN)
        .iter()
        .map(|b| ((b.start_ns - T0) / MIN, b.partial))
        .collect();
    assert_eq!(
        got,
        vec![(0, true), (1, false), (2, true), (10, true), (11, false)]
    );
    assert_eq!(
        bars(&mut s, 5 * MIN)
            .iter()
            .map(|b| b.partial)
            .collect::<Vec<_>>(),
        vec![true, true]
    );
}
