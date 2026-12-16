use rust_decimal::Decimal;
use std::str::FromStr;
use tickbrew_ctrader::convert::*;

fn d(s: &str) -> Decimal {
    Decimal::from_str(s).unwrap()
}

#[test]
fn integer_price_to_decimal() {
    assert_eq!(price_from_e5(123_000, 2).unwrap().to_string(), "1.23");
    assert_eq!(
        price_from_e5(53_423_782, 5).unwrap().to_string(),
        "534.23782"
    );
    assert_eq!(price_from_e5(123_000, 5).unwrap().to_string(), "1.23000");
}

#[test]
fn integer_price_rounds_half_away_from_zero() {
    assert_eq!(price_from_e5(123_500, 2).unwrap().to_string(), "1.24");
    assert_eq!(price_from_e5(123_499, 2).unwrap().to_string(), "1.23");
}

#[test]
fn half_away_from_zero_not_bankers() {
    assert_eq!(price_from_e5(122_500, 2).unwrap().to_string(), "1.23");
    assert_eq!(price_from_e5(-122_500, 2).unwrap().to_string(), "-1.23");
}

#[test]
fn out_of_range_digits_never_panic() {
    assert_eq!(price_from_e5(123_000, 29), None);
    assert_eq!(price_from_f64(1.5, 29), None);
    assert_eq!(price_to_f64(d("1.5"), 29), None);
    assert_eq!(ticks_from_deltas(&[(1, 1)], 29), None);
}

#[test]
fn f64_price_to_decimal_is_rounded_to_digits() {
    assert_eq!(
        price_from_f64(1.234_567_89, 5).unwrap().to_string(),
        "1.23457"
    );
    assert_eq!(price_from_f64(0.1 + 0.2, 5).unwrap().to_string(), "0.30000");
    assert_eq!(
        price_from_f64(534.23782, 5).unwrap().to_string(),
        "534.23782"
    );
    assert_eq!(price_from_f64(f64::NAN, 5), None);
}

#[test]
fn decimal_to_f64_rounds_to_digits_first() {
    assert_eq!(price_to_f64(d("1.234567"), 5), Some(1.23457));
    assert_eq!(price_to_f64(d("534.23782"), 5), Some(534.23782));
}

#[test]
fn volume_cents_to_units() {
    assert_eq!(volume_from_cents(1000).to_string(), "10.00");
    assert_eq!(volume_from_cents(-150).to_string(), "-1.50");
}

#[test]
fn money_with_money_digits() {
    assert_eq!(
        money_from_scaled(10_053_099_944, 8).unwrap().to_string(),
        "100.53099944"
    );
    assert_eq!(money_from_scaled(100, 29), None);
}

#[test]
fn milliseconds_and_minutes_to_nanoseconds() {
    assert_eq!(ms_to_ns(1_700_000_000_123), Some(1_700_000_000_123_000_000));
    assert_eq!(ms_to_ns(i64::MAX), None);
    assert_eq!(minutes_to_ns(1), Some(60_000_000_000));
    assert_eq!(
        minutes_to_ns(28_000_000),
        Some(28_000_000 * 60 * 1_000_000_000)
    );
    assert_eq!(minutes_to_ns(153_722_868), None);
}

#[test]
fn tick_deltas_to_absolute() {
    let raw = [(1_000, 123_000), (5, 100), (10, -50)];
    let ticks = ticks_from_deltas(&raw, 5).unwrap();
    assert_eq!(
        ticks,
        vec![
            (1_000_000_000, d("1.23000")),
            (1_005_000_000, d("1.23100")),
            (1_015_000_000, d("1.23050")),
        ]
    );
    assert_eq!(ticks_from_deltas(&[], 5).unwrap(), vec![]);
}
