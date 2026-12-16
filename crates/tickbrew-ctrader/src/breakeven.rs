//! Campaign breakeven: `P* = (Σ q·p + c/m) / Q` (`docs/ctrader-adapter-eval.md` section 10).

use rust_decimal::Decimal;

/// One fill: signed quantity (buy positive) at a price.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fill {
    pub qty: Decimal,
    pub price: Decimal,
}

/// Campaign breakeven price for `fills` with contract multiplier `multiplier` and total
/// `costs` in the quote currency (positive is a cost). `None` while the open quantity is zero,
/// when `multiplier` is not positive, or on decimal overflow.
pub fn campaign_breakeven(fills: &[Fill], multiplier: Decimal, costs: Decimal) -> Option<Decimal> {
    if multiplier <= Decimal::ZERO {
        return None;
    }
    let mut open = Decimal::ZERO;
    let mut sum = Decimal::ZERO;
    for f in fills {
        open = open.checked_add(f.qty)?;
        sum = sum.checked_add(f.qty.checked_mul(f.price)?)?;
    }
    if open.is_zero() {
        return None;
    }
    sum.checked_add(costs.checked_div(multiplier)?)?
        .checked_div(open)
}
