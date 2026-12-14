//! Gateway quote to egui-charts types. This is the only place where decimal strings become `f64` and nanosecond
//! timestamps become `DateTime<Utc>`.

use chrono::{DateTime, Utc};
use egui_charts::model::{Level1Quote, Tick};
use tickbrew_client::types::Quote;

/// Why a quote was not pushed to the chart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Dropped {
    /// `bid` or `ask` is not a finite decimal number.
    BadPrice,
    /// `ts_event` does not fit a timestamp.
    BadTime,
}

/// A finite `f64` from a decimal string; `None` for text, `inf` and `NaN`.
pub(super) fn finite(text: &str) -> Option<f64> {
    text.trim().parse::<f64>().ok().filter(|v| v.is_finite())
}

/// A size is optional on the wire; one that is missing, unreadable or negative counts as zero.
fn size(text: Option<&str>) -> f64 {
    text.and_then(finite).filter(|v| *v >= 0.0).unwrap_or(0.0)
}

/// Integer nanoseconds since the Unix epoch; `None` past what an `i64` holds.
pub fn ns_to_datetime(ns: u64) -> Option<DateTime<Utc>> {
    i64::try_from(ns).ok().map(DateTime::from_timestamp_nanos)
}

/// One Gateway quote as the pair the chart takes: a `Tick` of price = bid and size 0 (it builds the bars), and the
/// `Level1Quote` with bid and ask. `symbol` is the subscription's symbol (the sink ignores a quote of another one).
pub fn quote_to_pushes(quote: &Quote, symbol: &str) -> Result<(Tick, Level1Quote), Dropped> {
    let bid = finite(&quote.bid).ok_or(Dropped::BadPrice)?;
    let ask = finite(&quote.ask).ok_or(Dropped::BadPrice)?;
    let ts = ns_to_datetime(quote.ts_event).ok_or(Dropped::BadTime)?;
    let tick = Tick::new(ts, bid, 0.0, None);
    let level1 = Level1Quote {
        ts,
        symbol: symbol.to_owned(),
        bid,
        bid_size: size(quote.bid_size.as_deref()),
        ask,
        ask_size: size(quote.ask_size.as_deref()),
    };
    Ok((tick, level1))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quote(json: &str) -> Quote {
        serde_json::from_str(json).expect("quote json")
    }

    const PATH: &str = "adapter:/ctrader/Fusion/demo/49906084/instruments/cfd/EURUSD";

    #[test]
    fn a_quote_becomes_a_tick_at_the_bid_with_size_zero_and_a_level1_quote() {
        let q = quote(&format!(
            r#"{{"path":"{PATH}","bid":"1.08512","ask":"1.08519","bid_size":"1000000","ask_size":"2500000","ts_event":1767625220123456789}}"#
        ));
        let (tick, l1) = quote_to_pushes(&q, PATH).unwrap();
        assert_eq!(tick.price, 1.08512);
        assert_eq!(tick.size, 0.0);
        assert_eq!(tick.side, None);
        assert_eq!(tick.ts.timestamp_nanos_opt(), Some(1767625220123456789));
        assert_eq!(l1.symbol, PATH);
        assert_eq!((l1.bid, l1.ask), (1.08512, 1.08519));
        assert_eq!((l1.bid_size, l1.ask_size), (1000000.0, 2500000.0));
        assert_eq!(l1.ts, tick.ts);
    }

    #[test]
    fn missing_or_bad_sizes_are_zero_but_the_quote_is_kept() {
        let q = quote(&format!(
            r#"{{"path":"{PATH}","bid":"1.1","ask":"1.2","bid_size":"-5","ts_event":1}}"#
        ));
        let (_, l1) = quote_to_pushes(&q, PATH).unwrap();
        assert_eq!((l1.bid_size, l1.ask_size), (0.0, 0.0));
    }

    #[test]
    fn a_bad_bid_or_ask_is_dropped() {
        for (bid, ask) in [
            ("abc", "1.2"),
            ("1.1", ""),
            ("NaN", "1.2"),
            ("1.1", "inf"),
            ("1.1", "-inf"),
        ] {
            let q = quote(&format!(
                r#"{{"path":"{PATH}","bid":"{bid}","ask":"{ask}","ts_event":1}}"#
            ));
            assert_eq!(
                quote_to_pushes(&q, PATH).unwrap_err(),
                Dropped::BadPrice,
                "{bid} {ask}"
            );
        }
    }

    #[test]
    fn a_timestamp_past_i64_is_dropped() {
        let q = quote(&format!(
            r#"{{"path":"{PATH}","bid":"1.1","ask":"1.2","ts_event":18446744073709551615}}"#
        ));
        assert_eq!(quote_to_pushes(&q, PATH).unwrap_err(), Dropped::BadTime);
    }

    #[test]
    fn nanoseconds_become_a_utc_datetime() {
        let t = ns_to_datetime(1_767_625_220_123_456_789).unwrap();
        assert_eq!(t.to_rfc3339(), "2026-01-05T15:00:20.123456789+00:00");
        assert_eq!(
            ns_to_datetime(0).unwrap().to_rfc3339(),
            "1970-01-01T00:00:00+00:00"
        );
    }
}
