//! Open API rate limits: at most 50 requests per second, and at most 5 historical requests per
//! second (`docs/ctrader-adapter-eval.md` §8). Historical requests count against both limits.
//!
//! Each limit is a sliding window over *scheduled send times*: the n-th send is never earlier
//! than the (n-limit)-th send plus the window, so no window of that length holds more than
//! `limit` sends. The limiter only schedules; the caller sleeps until the returned instant.

use std::time::Duration;

use tokio::time::Instant;

/// Requests per second of all kinds.
pub const MAX_REQUESTS_PER_SECOND: usize = 50;
/// Historical requests per second.
pub const MAX_HISTORICAL_PER_SECOND: usize = 5;
/// One second plus a small margin for clock and network jitter.
pub const WINDOW: Duration = Duration::from_millis(1_050);

#[derive(Debug)]
struct SlidingWindow {
    limit: usize,
    window: Duration,
    /// Scheduled send times, sorted.
    sent: Vec<Instant>,
}

impl SlidingWindow {
    fn new(limit: usize, window: Duration) -> Self {
        Self {
            limit: limit.max(1),
            window,
            sent: Vec::new(),
        }
    }

    /// Whether a send at `t` keeps every run of `limit + 1` sends at least a window wide.
    fn fits(&self, t: Instant) -> bool {
        let mut all = self.sent.clone();
        let at = all.partition_point(|&x| x <= t);
        all.insert(at, t);
        all.windows(self.limit + 1)
            .all(|w| w[self.limit] - w[0] >= self.window)
    }

    /// Instants worth trying at or after `now`: `now` itself and the moments a window frees up.
    fn candidates(&self, now: Instant) -> impl Iterator<Item = Instant> + '_ {
        self.sent
            .iter()
            .map(|&s| s + self.window)
            .filter(move |&t| t > now)
    }

    fn commit(&mut self, at: Instant, now: Instant) {
        let i = self.sent.partition_point(|&x| x <= at);
        self.sent.insert(i, at);
        // Sends older than a window can no longer constrain anything at or after `now`.
        self.sent.retain(|&s| s + self.window > now);
    }
}

/// Schedules request sends within the Open API limits.
#[derive(Debug)]
pub struct RateLimiter {
    all: SlidingWindow,
    historical: SlidingWindow,
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new(MAX_REQUESTS_PER_SECOND, MAX_HISTORICAL_PER_SECOND)
    }
}

impl RateLimiter {
    pub fn new(max_per_second: usize, max_historical_per_second: usize) -> Self {
        Self {
            all: SlidingWindow::new(max_per_second, WINDOW),
            historical: SlidingWindow::new(max_historical_per_second, WINDOW),
        }
    }

    /// Reserves the earliest send slot at or after `now` and returns the instant at which the
    /// request may be written. A non-historical request is never held back by the historical limit.
    pub fn schedule(&mut self, now: Instant, historical: bool) -> Instant {
        let mut tries: Vec<Instant> = self.all.candidates(now).collect();
        if historical {
            tries.extend(self.historical.candidates(now));
        }
        tries.sort();
        let fits = |l: &Self, t: Instant| l.all.fits(t) && (!historical || l.historical.fits(t));
        let at = std::iter::once(now)
            .chain(tries)
            .find(|&t| fits(self, t))
            .unwrap_or(now);
        self.all.commit(at, now);
        if historical {
            self.historical.commit(at, now);
        }
        at
    }
}
