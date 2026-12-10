//! A token bucket per browser connection, so one tab cannot flood the topic.

use std::time::{Duration, Instant};

/// Allows bursts of `capacity` messages, refilled at one per `refill`.
#[derive(Debug, Clone)]
pub struct RateLimit {
    capacity: f64,
    per_second: f64,
    tokens: f64,
    last: Instant,
}

impl RateLimit {
    /// A full bucket of `capacity` tokens at `now`, gaining one every `refill`.
    pub fn new(capacity: u32, refill: Duration, now: Instant) -> Self {
        Self {
            capacity: f64::from(capacity),
            per_second: 1.0 / refill.as_secs_f64().max(f64::EPSILON),
            tokens: f64::from(capacity),
            last: now,
        }
    }

    /// Takes a token if there is one at `now`.
    pub fn allow(&mut self, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.last).as_secs_f64();
        self.last = now;
        self.tokens = (self.tokens + elapsed * self.per_second).min(self.capacity);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn burst_then_refill() {
        let t0 = Instant::now();
        let mut limit = RateLimit::new(3, Duration::from_secs(1), t0);
        assert!(limit.allow(t0));
        assert!(limit.allow(t0));
        assert!(limit.allow(t0));
        assert!(!limit.allow(t0), "the burst is used up");
        assert!(!limit.allow(t0 + Duration::from_millis(500)));
        assert!(
            limit.allow(t0 + Duration::from_millis(1100)),
            "one token back"
        );
        assert!(!limit.allow(t0 + Duration::from_millis(1200)));
    }

    #[test]
    fn never_holds_more_than_capacity() {
        let t0 = Instant::now();
        let mut limit = RateLimit::new(2, Duration::from_secs(1), t0);
        let later = t0 + Duration::from_secs(60);
        assert!(limit.allow(later));
        assert!(limit.allow(later));
        assert!(!limit.allow(later));
    }
}
