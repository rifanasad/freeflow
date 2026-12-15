//! Completion cache plus request coalescing.
//!
//! Two clients asking the same question at the same time should cost one
//! upstream call, not two: free quota is the scarce resource. A per-key async
//! mutex gives singleflight semantics without a wakeup window, because the
//! follower cannot proceed until the leader has published or abandoned.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

/// One cached completion.
#[derive(Debug, Clone)]
pub struct CacheEntry {
    /// Upstream status, always 200 for cached entries.
    pub status: u16,
    /// Upstream content type.
    pub content_type: String,
    /// Raw response body.
    pub body: Vec<u8>,
    /// When it was stored.
    pub stored: Instant,
    /// Lifetime at store time.
    pub ttl: Duration,
    /// Model that produced it, for diagnostics.
    pub label: String,
}

impl CacheEntry {
    /// Whether the entry is still within its lifetime.
    pub fn fresh(&self) -> bool {
        self.stored.elapsed() < self.ttl
    }
}

/// TTL cache with a coalescing table.
#[derive(Debug)]
pub struct Cache {
    entries: Mutex<HashMap<u64, CacheEntry>>,
    inflight: Mutex<HashMap<u64, Arc<AsyncMutex<()>>>>,
    enabled: AtomicBool,
    ttl_secs: AtomicU64,
    max_entries: AtomicUsize,
}

/// A reserved slot in the coalescing table.
///
/// Holds the per-key async mutex, so a follower blocks until the leader
/// publishes or abandons. Dropping the flight without publishing releases the
/// slot without caching anything.
#[derive(Debug)]
pub struct Flight {
    key: u64,
    slot: Arc<AsyncMutex<()>>,
    _guard: OwnedMutexGuard<()>,
}

impl Cache {
    /// New cache with the given policy.
    pub fn new(enabled: bool, ttl_secs: u64, max_entries: usize) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            enabled: AtomicBool::new(enabled),
            ttl_secs: AtomicU64::new(ttl_secs),
            max_entries: AtomicUsize::new(max_entries.max(1)),
        }
    }

    /// Apply a reloaded policy.
    pub fn configure(&self, enabled: bool, ttl_secs: u64, max_entries: usize) {
        self.enabled.store(enabled, Ordering::Relaxed);
        self.ttl_secs.store(ttl_secs, Ordering::Relaxed);
        self.max_entries.store(max_entries.max(1), Ordering::Relaxed);
        if !enabled {
            self.clear();
        }
    }

    /// Whether caching is on.
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    /// Current TTL.
    pub fn ttl(&self) -> Duration {
        Duration::from_secs(self.ttl_secs.load(Ordering::Relaxed))
    }

    /// Look up a fresh entry, dropping it when stale.
    pub fn get(&self, key: u64) -> Option<CacheEntry> {
        if !self.enabled() {
            return None;
        }
        let mut entries = self.lock_entries();
        match entries.get(&key) {
            Some(entry) if entry.fresh() => Some(entry.clone()),
            Some(_) => {
                entries.remove(&key);
                None
            }
            None => None,
        }
    }

    /// Store an entry, evicting expired rows first.
    pub fn put(&self, key: u64, mut entry: CacheEntry) {
        if !self.enabled() {
            return;
        }
        entry.ttl = self.ttl();
        let mut entries = self.lock_entries();
        if entries.len() >= self.max_entries.load(Ordering::Relaxed) {
            entries.retain(|_, candidate| candidate.fresh());
            if entries.len() >= self.max_entries.load(Ordering::Relaxed) {
                if let Some(oldest) = entries
                    .iter()
                    .min_by_key(|(_, candidate)| candidate.stored)
                    .map(|(key, _)| *key)
                {
                    entries.remove(&oldest);
                }
            }
        }
        entries.insert(key, entry);
    }

    /// Reserve `key`. The boolean is true when this caller is the leader.
    pub async fn begin(&self, key: u64) -> (Flight, bool) {
        let existing = {
            let mut inflight = self.lock_inflight();
            inflight.get(&key).cloned()
        };
        if let Some(slot) = existing {
            let guard = slot.clone().lock_owned().await;
            return (
                Flight {
                    key,
                    slot,
                    _guard: guard,
                },
                false,
            );
        }
        let slot = Arc::new(AsyncMutex::new(()));
        {
            let mut inflight = self.lock_inflight();
            inflight.insert(key, Arc::clone(&slot));
        }
        let guard = slot.clone().lock_owned().await;
        (
            Flight {
                key,
                slot,
                _guard: guard,
            },
            true,
        )
    }

    /// Cache a result and release the slot.
    pub fn publish(&self, flight: Flight, entry: CacheEntry) {
        self.put(flight.key, entry);
        self.release(flight);
    }

    /// Release the slot without caching anything.
    pub fn abandon(&self, flight: Flight) {
        self.release(flight);
    }

    /// Drop every cached entry.
    pub fn clear(&self) {
        self.lock_entries().clear();
    }

    /// Number of live entries, expired rows excluded.
    pub fn len(&self) -> usize {
        self.lock_entries().values().filter(|entry| entry.fresh()).count()
    }

    /// Whether the cache holds nothing fresh.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn release(&self, flight: Flight) {
        {
            let mut inflight = self.lock_inflight();
            let matches = inflight
                .get(&flight.key)
                .map(|slot| Arc::ptr_eq(slot, &flight.slot))
                .unwrap_or(false);
            if matches {
                inflight.remove(&flight.key);
            }
        }
        drop(flight);
    }

    fn lock_entries(&self) -> std::sync::MutexGuard<'_, HashMap<u64, CacheEntry>> {
        match self.entries.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn lock_inflight(&self) -> std::sync::MutexGuard<'_, HashMap<u64, Arc<AsyncMutex<()>>>> {
        match self.inflight.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(body: &str) -> CacheEntry {
        CacheEntry {
            status: 200,
            content_type: "application/json".to_string(),
            body: body.as_bytes().to_vec(),
            stored: Instant::now(),
            ttl: Duration::from_secs(60),
            label: "test".to_string(),
        }
    }

    #[test]
    fn stores_and_reads() {
        let cache = Cache::new(true, 60, 8);
        cache.put(1, entry("a"));
        assert_eq!(cache.get(1).map(|item| item.body), Some(b"a".to_vec()));
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn disabled_cache_is_inert() {
        let cache = Cache::new(false, 60, 8);
        cache.put(1, entry("a"));
        assert!(cache.get(1).is_none());
        assert!(cache.is_empty());
    }

    #[test]
    fn expiry_drops_entry() {
        let cache = Cache::new(true, 0, 8);
        cache.put(1, entry("a"));
        assert!(cache.get(1).is_none());
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn eviction_keeps_bound() {
        let cache = Cache::new(true, 60, 2);
        for key in 0..6 {
            cache.put(key, entry("x"));
        }
        assert!(cache.len() <= 2, "{}", cache.len());
    }

    #[tokio::test]
    async fn followers_wait_for_the_leader() {
        let cache = Arc::new(Cache::new(true, 60, 8));
        let (flight, leader) = cache.begin(7).await;
        assert!(leader);

        let follower_cache = Arc::clone(&cache);
        let follower = tokio::spawn(async move {
            let (flight, leader) = follower_cache.begin(7).await;
            assert!(!leader);
            let seen = follower_cache.get(7);
            follower_cache.abandon(flight);
            seen
        });

        tokio::time::sleep(Duration::from_millis(30)).await;
        cache.publish(flight, entry("answer"));
        let seen = follower.await.expect("join");
        assert_eq!(seen.map(|item| item.body), Some(b"answer".to_vec()));
    }

    #[tokio::test]
    async fn abandon_releases_the_slot() {
        let cache = Arc::new(Cache::new(true, 60, 8));
        let (flight, _) = cache.begin(9).await;
        cache.abandon(flight);
        let (flight, leader) = cache.begin(9).await;
        assert!(leader);
        cache.abandon(flight);
    }
}
