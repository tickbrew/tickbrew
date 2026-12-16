use rust_decimal::Decimal;
use rust_decimal::prelude::*;
use tickbrew_ctrader::breakeven::{Fill, campaign_breakeven};

fn f(q: i64, p: i64) -> Fill {
    Fill {
        qty: Decimal::from(q),
        price: Decimal::from(p),
    }
}

#[test]
fn long_campaign_from_the_design_document() {
    let mut fills = vec![f(2, 100), f(1, 106), f(-2, 110)];
    assert_eq!(
        campaign_breakeven(&fills, Decimal::ONE, Decimal::ZERO),
        Some(Decimal::from(86))
    );
    fills.push(f(1, 114));
    assert_eq!(
        campaign_breakeven(&fills, Decimal::ONE, Decimal::ZERO),
        Some(Decimal::from(100))
    );
}

#[test]
fn short_campaign() {
    let fills = [f(-2, 100), f(-1, 94)];
    assert_eq!(
        campaign_breakeven(&fills, Decimal::ONE, Decimal::ZERO),
        Some(Decimal::from(98))
    );
}

#[test]
fn cost_raises_a_long_and_lowers_a_short() {
    let long = [f(1, 100)];
    let c = Decimal::from(200);
    let m = Decimal::from(100);
    assert_eq!(campaign_breakeven(&long, m, c), Some(Decimal::from(102)));
    let short = [f(-1, 100)];
    assert_eq!(campaign_breakeven(&short, m, c), Some(Decimal::from(98)));
}

#[test]
fn credit_lowers_a_long() {
    assert_eq!(
        campaign_breakeven(&[f(1, 100)], Decimal::ONE, Decimal::from(-3)),
        Some(Decimal::from(97))
    );
}

#[test]
fn equal_long_and_short_has_no_breakeven() {
    assert_eq!(
        campaign_breakeven(&[f(1, 100), f(-1, 105)], Decimal::ONE, Decimal::ZERO),
        None
    );
    assert_eq!(campaign_breakeven(&[], Decimal::ONE, Decimal::ZERO), None);
}

#[test]
fn exact_decimals() {
    let fills = [
        Fill {
            qty: Decimal::from_str("0.1").unwrap(),
            price: Decimal::from_str("1.10000").unwrap(),
        },
        Fill {
            qty: Decimal::from_str("0.2").unwrap(),
            price: Decimal::from_str("1.20000").unwrap(),
        },
    ];
    // (0.11 + 0.24) / 0.3
    assert_eq!(
        campaign_breakeven(&fills, Decimal::ONE, Decimal::ZERO)
            .unwrap()
            .round_dp(5)
            .to_string(),
        "1.16667"
    );
}

#[test]
fn zero_multiplier_is_undefined() {
    assert_eq!(
        campaign_breakeven(&[f(1, 100)], Decimal::ZERO, Decimal::ONE),
        None
    );
}

#[test]
fn negative_multiplier_is_undefined() {
    assert_eq!(
        campaign_breakeven(&[f(1, 100)], Decimal::from(-1), Decimal::ONE),
        None
    );
}
