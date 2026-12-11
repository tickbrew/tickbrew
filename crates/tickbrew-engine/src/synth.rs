//! Deterministic synthetic quote source on an instrument's tick grid.
//!
//! Prices and sizes are integers scaled by the instrument's decimals (the tick grid is in units of the
//! smallest decimal), so no floating point is involved; formatting always uses the instrument's precision.

use tickbrew_proto::config::{Dec, InstrumentConfig};

/// Largest accepted scaled price (keeps every price well inside `i64`).
const MAX_SCALED: u128 = 1_000_000_000_000_000;

/// The price and size grid of one instrument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grid {
    pub price_precision: u8,
    pub size_precision: u8,
    /// One tick, scaled by `10^price_precision`.
    pub tick: i64,
    /// Start of the random walk, scaled.
    pub start: i64,
    /// Default bid and ask size, scaled by `10^size_precision`.
    pub top_size: u64,
    /// One size increment, scaled by `10^size_precision`.
    size_step: u64,
}

impl Grid {
    pub fn new(instrument: &InstrumentConfig) -> Result<Self, String> {
        let price_precision = instrument.price_precision();
        let size_precision = instrument.size_precision();
        let scaled = |name: &str, v: &str, precision: u8| -> Result<u128, String> {
            Dec::parse(v)
                .and_then(|d| d.at_scale(precision))
                .filter(|m| *m > 0 && *m <= MAX_SCALED)
                .ok_or_else(|| format!("instrument {}: invalid {name} {v:?}", instrument.symbol))
        };
        let to_i64 = |v: u128| i64::try_from(v).map_err(|e| e.to_string());
        let to_u64 = |v: u128| u64::try_from(v).map_err(|e| e.to_string());
        Ok(Self {
            price_precision,
            size_precision,
            tick: to_i64(scaled("tick_size", &instrument.tick_size, price_precision)?)?,
            start: to_i64(scaled(
                "start_price",
                &instrument.start_price,
                price_precision,
            )?)?,
            top_size: to_u64(scaled("top_size", &instrument.top_size, size_precision)?)?,
            size_step: to_u64(scaled(
                "size_increment",
                &instrument.size_increment,
                size_precision,
            )?)?,
        })
    }

    fn fmt(value: u128, precision: u8) -> String {
        if precision == 0 {
            return value.to_string();
        }
        let unit = 10u128.pow(u32::from(precision));
        format!(
            "{}.{:0width$}",
            value / unit,
            value % unit,
            width = usize::from(precision)
        )
    }

    /// Formats a scaled price (`10025` at 2 decimals is `"100.25"`).
    pub fn fmt_price(&self, price: i64) -> String {
        Self::fmt(price.max(0).unsigned_abs().into(), self.price_precision)
    }

    /// Formats a scaled size.
    pub fn fmt_size(&self, size: u64) -> String {
        Self::fmt(size.into(), self.size_precision)
    }

    /// Parses a script price: positive and on the tick grid.
    pub fn parse_price(&self, s: &str) -> Result<i64, String> {
        let err = || format!("invalid script price {s:?}");
        let scaled = Dec::parse(s)
            .and_then(|d| d.at_scale(self.price_precision))
            .filter(|m| *m > 0)
            .ok_or_else(err)?;
        if scaled > MAX_SCALED {
            return Err(format!("script price {s:?} is out of range"));
        }
        let price = i64::try_from(scaled).map_err(|_| err())?;
        if price % self.tick != 0 {
            return Err(format!("script price {s:?} is not a multiple of the tick"));
        }
        Ok(price)
    }

    /// Parses a script size: positive and a multiple of the size increment.
    pub fn parse_size(&self, s: &str) -> Result<u64, String> {
        let err = || format!("invalid script size {s:?}");
        let scaled = Dec::parse(s)
            .and_then(|d| d.at_scale(self.size_precision))
            .filter(|m| *m > 0 && *m <= MAX_SCALED)
            .ok_or_else(err)?;
        let size = u64::try_from(scaled).map_err(|_| err())?;
        if size % self.size_step != 0 {
            return Err(format!(
                "script size {s:?} is not a multiple of the size increment"
            ));
        }
        Ok(size)
    }
}

/// Top-of-book prices, scaled, and the size quoted on both sides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Top {
    pub bid: i64,
    pub ask: i64,
    pub size: u64,
}

/// Deterministic splitmix64 generator.
#[derive(Debug, Clone)]
pub struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// Source of synthetic top-of-book quotes for one instrument.
#[derive(Debug, Clone)]
pub struct QuoteSource {
    grid: Grid,
    kind: Kind,
}

#[derive(Debug, Clone)]
enum Kind {
    Walk {
        rng: SplitMix64,
        bid: i64,
        floor: i64,
        first: bool,
    },
    Script {
        steps: Vec<(i64, Option<u64>)>,
        index: usize,
    },
}

impl QuoteSource {
    /// Seeded random walk from the grid's start price: each step moves the bid by -1, 0 or +1 tick, never
    /// below half the start price (rounded down to the tick, at least one tick).
    pub fn walk(seed: u64, grid: Grid) -> Self {
        let floor = (grid.start / 2 / grid.tick * grid.tick).max(grid.tick);
        Self {
            kind: Kind::Walk {
                rng: SplitMix64(seed),
                bid: grid.start,
                floor,
                first: true,
            },
            grid,
        }
    }

    /// Scripted series: `<bid>` or `<bid> <size>` per line (blank lines and `#` comments skipped), ask = bid +
    /// one tick, then the last step is held.
    pub fn script(text: &str, grid: Grid) -> Result<Self, String> {
        let steps = text
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(|line| {
                let mut parts = line.split_whitespace();
                let bid = grid.parse_price(parts.next().unwrap_or_default())?;
                let size = parts.next().map(|s| grid.parse_size(s)).transpose()?;
                if parts.next().is_some() {
                    return Err(format!("invalid script line {line:?}"));
                }
                Ok((bid, size))
            })
            .collect::<Result<Vec<_>, String>>()?;
        if steps.is_empty() {
            return Err("script has no prices".into());
        }
        Ok(Self {
            grid,
            kind: Kind::Script { steps, index: 0 },
        })
    }

    pub fn grid(&self) -> &Grid {
        &self.grid
    }

    /// The next top of book.
    pub fn next_top(&mut self) -> Top {
        let (tick, default_size) = (self.grid.tick, self.grid.top_size);
        let top = |bid: i64, size: Option<u64>| Top {
            bid,
            ask: bid + tick,
            size: size.unwrap_or(default_size),
        };
        match &mut self.kind {
            Kind::Walk {
                rng,
                bid,
                floor,
                first,
            } => {
                if *first {
                    *first = false;
                } else {
                    let step = (rng.next() % 3) as i64 - 1;
                    *bid = (*bid + step * tick).max(*floor);
                }
                let bid = *bid;
                top(bid, None)
            }
            Kind::Script { steps, index } => {
                let (bid, size) = steps[(*index).min(steps.len() - 1)];
                *index += 1;
                top(bid, size)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn instrument(tick: &str, step: &str, start: &str, top: &str) -> InstrumentConfig {
        InstrumentConfig {
            symbol: "X".into(),
            tick_size: tick.into(),
            size_increment: step.into(),
            quote_currency: "USD".into(),
            start_price: start.into(),
            top_size: top.into(),
            description: None,
            asset_class: None,
            category: None,
        }
    }

    fn syn() -> Grid {
        Grid::new(&instrument("0.25", "1", "100.00", "10")).unwrap()
    }

    #[test]
    fn same_seed_same_series_on_the_tick_grid() {
        let series = |seed| {
            let mut s = QuoteSource::walk(seed, syn());
            (0..200).map(|_| s.next_top()).collect::<Vec<_>>()
        };
        assert_eq!(series(42), series(42));
        assert_ne!(series(42), series(43));
        for t in series(42) {
            assert_eq!(t.bid % 25, 0);
            assert_eq!(t.ask, t.bid + 25);
            assert!(t.bid >= 5_000);
            assert_eq!(t.size, 10);
        }
        assert_eq!(
            series(42)[0],
            Top {
                bid: 10_000,
                ask: 10_025,
                size: 10
            }
        );
    }

    #[test]
    fn other_grids_use_their_own_tick_precision_and_start() {
        let grid = Grid::new(&instrument("0.0001", "1000", "1.0850", "1000000")).unwrap();
        let mut s = QuoteSource::walk(7, grid.clone());
        let first = s.next_top();
        assert_eq!(
            (grid.fmt_price(first.bid), grid.fmt_price(first.ask)),
            ("1.0850".into(), "1.0851".into())
        );
        assert_eq!(grid.fmt_size(first.size), "1000000");
        for _ in 0..500 {
            let t = s.next_top();
            assert!(t.bid >= 5_000 && t.ask == t.bid + 1, "{t:?}");
        }
        let grid = Grid::new(&instrument("5", "0.001", "20000", "0.5")).unwrap();
        assert_eq!(grid.fmt_size(500), "0.500");
        assert_eq!(grid.fmt_price(20_000), "20000");
    }

    #[test]
    fn script_replays_then_holds_with_optional_sizes() {
        let mut s = QuoteSource::script("100.00\n# comment\n\n99.5 4\n99.50\n", syn()).unwrap();
        let tops: Vec<_> = (0..5).map(|_| s.next_top()).collect();
        let bids: Vec<_> = tops.iter().map(|t| t.bid).collect();
        assert_eq!(bids, vec![10_000, 9_950, 9_950, 9_950, 9_950]);
        let sizes: Vec<_> = tops.iter().map(|t| t.size).collect();
        assert_eq!(sizes, vec![10, 4, 10, 10, 10]);
    }

    #[test]
    fn script_errors_and_formatting() {
        let g = syn;
        assert!(QuoteSource::script("", g()).is_err());
        assert!(QuoteSource::script("abc", g()).is_err());
        assert!(QuoteSource::script("1.234", g()).is_err());
        assert!(
            QuoteSource::script("100.10", g()).is_err(),
            "off the tick grid"
        );
        assert!(QuoteSource::script("100.00 0", g()).is_err());
        assert!(
            QuoteSource::script("100.00 1.5", g()).is_err(),
            "off the size grid"
        );
        assert!(QuoteSource::script("100.00 1 2", g()).is_err());
        assert!(QuoteSource::script("92233720368547758", g()).is_err());
        assert!(QuoteSource::script("99999999999999999999", g()).is_err());
        assert_eq!(g().fmt_price(10_025), "100.25");
        assert_eq!(g().fmt_price(9_905), "99.05");
    }
}
