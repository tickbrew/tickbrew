//! Wire conversions to TickBrew's rule: prices are exact decimals, timestamps are integer
//! nanoseconds. Rounding is half away from zero.

use rust_decimal::prelude::*;

const NS_PER_MS: i64 = 1_000_000;
const NS_PER_MINUTE: i64 = 60 * 1_000_000_000;

/// Largest scale `Decimal` supports.
const MAX_SCALE: u32 = 28;

fn round_to_digits(d: Decimal, digits: u32) -> Option<Decimal> {
    if digits > MAX_SCALE {
        return None;
    }
    let mut r = d.round_dp_with_strategy(digits, RoundingStrategy::MidpointAwayFromZero);
    // Pad to `digits` places so "1.23000" keeps the symbol's display precision.
    r.rescale(digits);
    Some(r)
}

/// Integer price in 1/100000 units to a decimal rounded to `digits`; `None` if `digits` > 28.
pub fn price_from_e5(raw: i64, digits: u32) -> Option<Decimal> {
    round_to_digits(Decimal::new(raw, 5), digits)
}

/// `f64` price from the venue to a decimal rounded to `digits`; `None` for NaN, infinity or
/// `digits` > 28.
pub fn price_from_f64(price: f64, digits: u32) -> Option<Decimal> {
    round_to_digits(Decimal::from_f64(price)?, digits)
}

/// Decimal price to the `f64` sent on orders, rounded to `digits` first.
pub fn price_to_f64(price: Decimal, digits: u32) -> Option<f64> {
    round_to_digits(price, digits)?.to_f64()
}

/// Volume in cents of a unit to units (`1000` is `10.00`).
pub fn volume_from_cents(cents: i64) -> Decimal {
    Decimal::new(cents, 2)
}

/// Money scaled by `10^money_digits` to a decimal; `None` if `money_digits` > 28.
pub fn money_from_scaled(raw: i64, money_digits: u32) -> Option<Decimal> {
    Decimal::try_new(raw, money_digits).ok()
}

/// Milliseconds to nanoseconds; `None` on overflow.
pub fn ms_to_ns(ms: i64) -> Option<i64> {
    ms.checked_mul(NS_PER_MS)
}

/// Trend bar `utcTimestampInMinutes` to nanoseconds; `None` on overflow.
pub fn minutes_to_ns(minutes: u32) -> Option<i64> {
    i64::from(minutes).checked_mul(NS_PER_MINUTE)
}

/// Historical ticks `(timestamp_ms, tick_e5)`: the first element is absolute, the others are
/// deltas from the previous element. Returns absolute `(ns, price)` pairs; `None` on overflow.
pub fn ticks_from_deltas(raw: &[(i64, i64)], digits: u32) -> Option<Vec<(i64, Decimal)>> {
    let (mut ts, mut px) = (0i64, 0i64);
    raw.iter()
        .map(|&(dt, dp)| {
            ts = ts.checked_add(dt)?;
            px = px.checked_add(dp)?;
            Some((ms_to_ns(ts)?, price_from_e5(px, digits)?))
        })
        .collect()
}
