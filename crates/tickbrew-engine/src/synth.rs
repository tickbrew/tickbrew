//! Deterministic synthetic quote source on the 0.25 tick grid.
//!
//! Prices are integers in hundredths (cents) so no floating point is involved; formatting always uses two
//! decimals, matching the instrument's price precision.

/// One tick (0.25) in hundredths.
pub const TICK: i64 = 25;
/// Lowest bid the random walk visits (50.00).
const FLOOR: i64 = 5_000;
/// Largest accepted script price in hundredths (1,000,000,000.00).
const MAX_PRICE: i64 = 100_000_000_000;
/// Starting bid of the random walk (100.00).
const START: i64 = 10_000;

/// Top-of-book prices in hundredths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Top {
    pub bid: i64,
    pub ask: i64,
}

impl Top {
    fn from_bid(bid: i64) -> Self {
        Self {
            bid,
            ask: bid + TICK,
        }
    }
}

/// Formats hundredths as a two-decimal string (`10025` -> `"100.25"`).
pub fn fmt_price(cents: i64) -> String {
    format!("{}.{:02}", cents / 100, cents % 100)
}

/// Parses a non-negative decimal with at most two decimals into hundredths.
pub fn parse_price(s: &str) -> Result<i64, String> {
    let s = s.trim();
    let (int, frac) = s.split_once('.').unwrap_or((s, ""));
    if int.is_empty()
        || frac.len() > 2
        || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit())
    {
        return Err(format!("invalid script price {s:?}"));
    }
    let err = || format!("invalid script price {s:?}");
    let int: i64 = int.parse().map_err(|_| err())?;
    let frac: i64 = format!("{frac:0<2}").parse().map_err(|_| err())?;
    let cents = int
        .checked_mul(100)
        .and_then(|c| c.checked_add(frac))
        .filter(|c| *c <= MAX_PRICE)
        .ok_or_else(|| format!("script price {s:?} is out of range"))?;
    Ok(cents)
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

/// Source of synthetic top-of-book quotes.
#[derive(Debug, Clone)]
pub enum QuoteSource {
    Walk {
        rng: SplitMix64,
        bid: i64,
        first: bool,
    },
    Script {
        bids: Vec<i64>,
        index: usize,
    },
}

impl QuoteSource {
    /// Seeded random walk: each step moves the bid by -1, 0 or +1 tick.
    pub fn walk(seed: u64) -> Self {
        Self::Walk {
            rng: SplitMix64(seed),
            bid: START,
            first: true,
        }
    }

    /// Scripted series: one bid per line (blank lines and `#` comments skipped), ask = bid + one tick, then
    /// the last value is held.
    pub fn script(text: &str) -> Result<Self, String> {
        let bids = text
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(parse_price)
            .collect::<Result<Vec<_>, _>>()?;
        if bids.is_empty() {
            return Err("script has no prices".into());
        }
        Ok(Self::Script { bids, index: 0 })
    }

    /// The next top of book.
    pub fn next_top(&mut self) -> Top {
        match self {
            Self::Walk { rng, bid, first } => {
                if *first {
                    *first = false;
                } else {
                    let step = (rng.next() % 3) as i64 - 1;
                    *bid = (*bid + step * TICK).max(FLOOR);
                }
                Top::from_bid(*bid)
            }
            Self::Script { bids, index } => {
                let bid = bids[(*index).min(bids.len() - 1)];
                *index += 1;
                Top::from_bid(bid)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_seed_same_series_on_the_tick_grid() {
        let series = |seed| {
            let mut s = QuoteSource::walk(seed);
            (0..200).map(|_| s.next_top()).collect::<Vec<_>>()
        };
        assert_eq!(series(42), series(42));
        assert_ne!(series(42), series(43));
        for t in series(42) {
            assert_eq!(t.bid % TICK, 0);
            assert_eq!(t.ask, t.bid + TICK);
            assert!(t.bid >= FLOOR);
        }
        assert_eq!(
            series(42)[0],
            Top {
                bid: 10_000,
                ask: 10_025
            }
        );
    }

    #[test]
    fn script_replays_then_holds() {
        let mut s = QuoteSource::script("100.00\n# comment\n\n99.5\n99.50\n").unwrap();
        let bids: Vec<_> = (0..5).map(|_| s.next_top().bid).collect();
        assert_eq!(bids, vec![10_000, 9_950, 9_950, 9_950, 9_950]);
    }

    #[test]
    fn script_errors_and_formatting() {
        assert!(QuoteSource::script("").is_err());
        assert!(QuoteSource::script("abc").is_err());
        assert!(QuoteSource::script("1.234").is_err());
        assert!(QuoteSource::script("92233720368547758").is_err());
        assert!(QuoteSource::script("99999999999999999999").is_err());
        assert_eq!(fmt_price(10_025), "100.25");
        assert_eq!(fmt_price(9_905), "99.05");
    }
}
