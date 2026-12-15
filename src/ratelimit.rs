//! Per-egress token buckets.
//!
//! Free tiers rate limit by IP, so the cheapest way to avoid a `429` is to
//! spread requests over endpoints and space them out. A bucket per proxy key
//! does both: the scheduler only chooses a proxy that has a token, and when
//! every bucket is empty it sleeps exactly as long as the nearest refill
//! instead of hammering the upstream.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Entries kept before stale buckets are dropped.
const PRUNE_AT: usize = 16_384;

#[derive(Debug)]
struct Bucket {
    tokens: f64,
    last: Instant,
}

/// Token bucket registry.
#[derive(Debug)]
pub struct RateLimiter {
    rpm: AtomicU32,
    buckets: Mutex<HashMap<String, Bucket>>,
}

impl RateLimiter {
    /// New limiter with `rpm` requests per minute per key.
    pub fn new(rpm: u32) -> Self {
        Self {
            rpm: AtomicU32::new(rpm.max(1)),
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Change the configured rate, keeping existing buckets.
    pub fn set_rate(&self, rpm: u32) {
        self.rpm.store(rpm.max(1), Ordering::Relaxed);
    }

    /// Configured requests per minute.
    pub fn rate(&self) -> u32 {
        self.rpm.load(Ordering::Relaxed)
    }

    /// Take one token for `key` if one is available.
    pub fn try_take(&self, key: &str) -> bool {
        let rpm = f64::from(self.rate());
        let capacity = rpm.max(1.0);
        let per_second = rpm / 60.0;
        let mut buckets = self.lock();
        if buckets.len() > PRUNE_AT {
            prune(&mut buckets);
        }
        let now = Instant::now();
        let bucket = buckets.entry(key.to_string()).or_insert(Bucket {
            tokens: capacity,
            last: now,
        });
        let elapsed = now.duration_since(bucket.last).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * per_second).min(capacity);
        bucket.last = now;
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// Whether `key` has a token, without consuming it.
    pub fn has_token(&self, key: &str) -> bool {
        let per_second = f64::from(self.rate()) / 60.0;
        let buckets = self.lock();
        match buckets.get(key) {
            None => true,
            Some(bucket) => {
                let tokens = bucket.tokens + bucket.last.elapsed().as_secs_f64() * per_second;
                tokens >= 1.0
            }
        }
    }

    /// How long until `key` has a token again.
    pub fn next_token(&self, key: &str) -> Duration {
        let rpm = f64::from(self.rate());
        let per_second = rpm / 60.0;
        let buckets = self.lock();
        let Some(bucket) = buckets.get(key) else {
            return Duration::ZERO;
        };
        let elapsed = bucket.last.elapsed().as_secs_f64();
        let tokens = (bucket.tokens + elapsed * per_second).min(rpm.max(1.0));
        if tokens >= 1.0 {
            return Duration::ZERO;
        }
        let wait = (1.0 - tokens) / per_second;
        Duration::from_secs_f64(wait.clamp(0.01, 30.0))
    }

    /// Number of buckets currently tracked.
    pub fn tracked(&self) -> usize {
        self.lock().len()
    }

    /// Forget every bucket.
    pub fn clear(&self) {
        self.lock().clear();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Bucket>> {
        match self.buckets.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

fn prune(buckets: &mut HashMap<String, Bucket>) {
    let stale = Duration::from_secs(300);
    buckets.retain(|_, bucket| bucket.last.elapsed() < stale);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_request_passes_then_budget_is_enforced() {
        let limiter = RateLimiter::new(60);
        assert!(limiter.try_take("a"));
        // Capacity is the full minute budget, so the next 59 also pass.
        let mut granted = 1;
        for _ in 0..120 {
            if limiter.try_take("a") {
                granted += 1;
            }
        }
        assert!(granted >= 60, "{granted}");
        assert!(granted <= 61, "{granted}");
    }

    #[test]
    fn keys_are_independent() {
        let limiter = RateLimiter::new(1);
        assert!(limiter.try_take("a"));
        assert!(!limiter.try_take("a"));
        assert!(limiter.try_take("b"));
    }

    #[test]
    fn refill_is_bounded_and_positive() {
        let limiter = RateLimiter::new(60);
        assert!(limiter.try_take("a"));
        let wait = limiter.next_token("a");
        assert!(wait <= Duration::from_secs(2), "{wait:?}");
    }

    #[test]
    fn unknown_key_has_no_wait() {
        let limiter = RateLimiter::new(60);
        assert_eq!(limiter.next_token("never-seen"), Duration::ZERO);
    }

    #[test]
    fn clear_resets_tracking() {
        let limiter = RateLimiter::new(60);
        assert!(limiter.try_take("a"));
        assert_eq!(limiter.tracked(), 1);
        limiter.clear();
        assert_eq!(limiter.tracked(), 0);
    }
}
