//! Open API rate limits: at most 50 requests per second, and at most 5 historical requests per
//! second (`docs/ctrader-adapter-eval.md` §8). Historical requests count against both limits.
//!
//! Each limit is a sliding window over *scheduled send times*: the n-th send is never earlier
//! than the (n-limit)-th send plus the window, so no window of that length holds more than
//! `limit` sends. The limiter only schedules; the caller sleeps until the returned instant.

use std::collections::VecDeque;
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
    sent: VecDeque<Instant>,
}

impl SlidingWindow {
    fn new(limit: usize, window: Duration) -> Self {
        Self { limit: limit.max(1), window, sent: VecDeque::new() }
    }

    /// Earliest instant at or after `now` that keeps the limit; sends stay in order.
    fn earliest(&self, now: Instant) -> Instant {
        let mut at = now;
        if let Some(&last) = self.sent.back() {
            at = at.max(last);
        }
        if self.sent.len() >= self.limit {
            at = at.max(self.sent[self.sent.len() - self.limit] + self.window);
        }
        at
    }

    fn commit(&mut self, at: Instant) {
        self.sent.push_back(at);
        while self.sent.len() > self.limit {
            self.sent.pop_front();
        }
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

    /// Reserves the next send slot and returns the instant at which the request may be written.
    pub fn schedule(&mut self, now: Instant, historical: bool) -> Instant {
        let mut at = self.all.earliest(now);
        if historical {
            at = at.max(self.historical.earliest(now));
        }
        self.all.commit(at);
        if historical {
            self.historical.commit(at);
        }
        at
    }
}
