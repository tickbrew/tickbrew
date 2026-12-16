use std::time::Duration;

use tickbrew_ctrader::rate::{
    MAX_HISTORICAL_PER_SECOND, MAX_REQUESTS_PER_SECOND, RateLimiter, WINDOW,
};
use tokio::time::Instant;

#[test]
fn fifty_requests_per_second_then_the_next_waits_a_window() {
    let mut l = RateLimiter::default();
    let t0 = Instant::now();
    for i in 0..MAX_REQUESTS_PER_SECOND {
        assert_eq!(l.schedule(t0, false), t0, "request {i}");
    }
    assert_eq!(l.schedule(t0, false), t0 + WINDOW);
    assert_eq!(l.schedule(t0, false), t0 + WINDOW);
}

#[test]
fn five_historical_requests_per_second_and_others_are_unaffected() {
    let mut l = RateLimiter::default();
    let t0 = Instant::now();
    for i in 0..MAX_HISTORICAL_PER_SECOND {
        assert_eq!(l.schedule(t0, true), t0, "historical {i}");
    }
    assert_eq!(l.schedule(t0, true), t0 + WINDOW);
    // A non-historical request is not held back by the historical limit.
    assert_eq!(l.schedule(t0, false), t0);
    // Time passing frees the window.
    let mut l = RateLimiter::default();
    for _ in 0..MAX_HISTORICAL_PER_SECOND {
        l.schedule(t0, true);
    }
    let later = t0 + WINDOW + Duration::from_millis(1);
    assert_eq!(l.schedule(later, true), later);
}

#[test]
fn historical_requests_also_count_against_the_overall_limit() {
    let mut l = RateLimiter::default();
    let t0 = Instant::now();
    for _ in 0..MAX_REQUESTS_PER_SECOND - 2 {
        assert_eq!(l.schedule(t0, false), t0);
    }
    assert_eq!(l.schedule(t0, true), t0);
    assert_eq!(l.schedule(t0, true), t0);
    // 50 sent in this window: the third historical request waits for both limits.
    assert_eq!(l.schedule(t0, true), t0 + WINDOW);
}

#[test]
fn no_window_holds_more_than_the_limit() {
    let mut l = RateLimiter::new(5, 2);
    let t0 = Instant::now();
    let times: Vec<Instant> = (0..40).map(|i| l.schedule(t0, i % 3 == 0)).collect();
    for (i, &t) in times.iter().enumerate() {
        let in_window = times
            .iter()
            .filter(|&&x| x >= t && x < t + Duration::from_secs(1))
            .count();
        assert!(
            in_window <= 5,
            "{in_window} sends in the second starting at send {i}"
        );
    }
    for (i, &t) in times.iter().enumerate().filter(|(i, _)| i % 3 == 0) {
        let hist = times
            .iter()
            .enumerate()
            .filter(|(j, x)| j % 3 == 0 && **x >= t && **x < t + Duration::from_secs(1))
            .count();
        assert!(
            hist <= 2,
            "{hist} historical sends in the second starting at send {i}"
        );
    }
}
