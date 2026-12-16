//! Shared application state plus the background refresh loop.
//!
//! [`App`] owns everything a request needs: the live configuration, the model
//! catalog, the proxy pool, per-egress client cache, rate limiter, completion
//! cache and metrics. It is cloned by `Arc` into the axum handlers, so every
//! field is either lock-protected or atomic.

use std::fmt;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::future::join_all;
use futures_util::{FutureExt, StreamExt};
use serde::Serialize;
use tokio::sync::{oneshot, Mutex, RwLock};

use crate::cache::Cache;
use crate::catalog::Catalog;
use crate::config::Config;
use crate::egress::Egress;
use crate::error::{Error, Result};
use crate::identity::Identity;
use crate::metrics::Metrics;
use crate::model::unix_now;
use crate::proxy::{PoolLimits, ProxyPool};
use crate::ratelimit::RateLimiter;

/// Hard cap on one downloaded proxy list.
const MAX_LIST_BYTES: usize = 16 * 1024 * 1024;
/// Sources consulted per refresh; extra entries are ignored.
const MAX_SOURCES: usize = 12;
/// Probe batches per sweep before the cycle waits for the next tick.
const MAX_PROBE_BATCHES: usize = 12;

/// Everything a request handler touches.
#[derive(Debug)]
pub struct App {
    config: RwLock<Arc<Config>>,
    config_path: PathBuf,
    /// Live model table.
    pub catalog: Arc<Catalog>,
    /// Rotating egress pool.
    pub pool: Arc<ProxyPool>,
    /// Per-egress token buckets.
    pub limiter: Arc<RateLimiter>,
    /// Completion cache and coalescing table.
    pub cache: Arc<Cache>,
    /// Client cache, one client per proxy.
    pub egress: RwLock<Egress>,
    /// Process counters.
    pub metrics: Arc<Metrics>,
    /// OpenCode identity headers.
    pub identity: Identity,
    started_at: u64,
    last_pool_refresh: AtomicU64,
    last_catalog_refresh: AtomicU64,
    refresh_state: Mutex<RefreshState>,
}

/// Coalescing state for the refresh cycle.
///
/// Only one refresh runs at a time. Callers that arrive while a cycle is in
/// flight wait for it and receive the same report, so an admin refresh never
/// answers with a zeroed placeholder.
#[derive(Default)]
struct RefreshState {
    running: bool,
    waiters: Vec<oneshot::Sender<RefreshReport>>,
}

impl fmt::Debug for RefreshState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RefreshState")
            .field("running", &self.running)
            .field("waiters", &self.waiters.len())
            .finish()
    }
}

/// Outcome of a configuration reload.
#[derive(Debug, Clone, Serialize)]
pub struct ReloadReport {
    /// Always true; failures are returned as errors instead.
    pub ok: bool,
    /// Listener address from the new configuration.
    pub bind: String,
    /// Enabled provider count.
    pub providers: usize,
    /// Configured proxy list count.
    pub proxy_sources: usize,
    /// Per-egress rate limit.
    pub rpm_per_egress: u32,
    /// Whether the completion cache is on.
    pub cache_enabled: bool,
}

/// Outcome of one refresh cycle.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct RefreshReport {
    /// Proxy entries retained after the merge.
    pub proxies: usize,
    /// Sources that answered.
    pub sources_ok: usize,
    /// Sources that failed.
    pub sources_failed: usize,
    /// Models in the catalog after the refresh.
    pub models: usize,
    /// Proxies that passed a liveness probe.
    pub verified_proxies: usize,
}

impl App {
    /// Build the runtime state from a validated configuration.
    pub async fn new(config: Config, config_path: PathBuf) -> Result<Arc<Self>> {
        config.validate()?;
        let connect = Duration::from_secs(config.egress.connect_timeout_secs.max(1));
        let attempt = Duration::from_secs(config.egress.attempt_timeout_secs.max(1));
        let egress = Egress::new(connect, attempt)?;
        let catalog = Arc::new(Catalog::bootstrap(&config));
        let pool = Arc::new(ProxyPool::new(PoolLimits::from(&config.egress)));
        let limiter = Arc::new(RateLimiter::new(config.routing.rpm_per_egress));
        let cache = Arc::new(Cache::new(
            config.cache.enabled,
            config.cache.ttl_secs,
            config.cache.max_entries,
        ));
        Ok(Arc::new(Self {
            config: RwLock::new(Arc::new(config)),
            config_path,
            catalog,
            pool,
            limiter,
            cache,
            egress: RwLock::new(egress),
            metrics: Arc::new(Metrics::new()),
            identity: Identity::new(),
            started_at: unix_now(),
            last_pool_refresh: AtomicU64::new(0),
            last_catalog_refresh: AtomicU64::new(0),
            refresh_state: Mutex::new(RefreshState::default()),
        }))
    }

    /// Current configuration snapshot.
    pub async fn config(&self) -> Arc<Config> {
        Arc::clone(&*self.config.read().await)
    }

    /// Path the configuration was loaded from.
    pub fn config_path(&self) -> &PathBuf {
        &self.config_path
    }

    /// Configured admin token; empty means the admin surface is open.
    pub async fn admin_token(&self) -> String {
        self.config.read().await.server.admin_token.clone()
    }

    /// Build version.
    pub fn version(&self) -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    /// Seconds since startup.
    pub fn uptime(&self) -> u64 {
        unix_now().saturating_sub(self.started_at)
    }

    /// Last successful proxy refresh, as a Unix timestamp.
    pub fn last_pool_refresh(&self) -> u64 {
        self.last_pool_refresh.load(Ordering::Relaxed)
    }

    /// Last successful catalog refresh, as a Unix timestamp.
    pub fn last_catalog_refresh(&self) -> u64 {
        self.last_catalog_refresh.load(Ordering::Relaxed)
    }

    /// A request can be served: the catalog is populated and at least one
    /// egress path exists.
    pub async fn ready(&self) -> bool {
        let config = self.config().await;
        if self.catalog.is_empty() {
            return false;
        }
        let available = self.pool.available().await;
        config.egress.direct || available >= config.egress.min_available.max(1)
    }

    /// Reload the configuration file and apply it to every component.
    pub async fn reload(&self) -> Result<ReloadReport> {
        let config = Config::load(&self.config_path)?;
        let connect = Duration::from_secs(config.egress.connect_timeout_secs.max(1));
        let attempt = Duration::from_secs(config.egress.attempt_timeout_secs.max(1));
        {
            let mut egress = self.egress.write().await;
            egress.reconfigure(connect, attempt)?;
        }
        self.pool
            .set_limits(PoolLimits::from(&config.egress))
            .await;
        self.limiter.set_rate(config.routing.rpm_per_egress);
        self.cache.configure(
            config.cache.enabled,
            config.cache.ttl_secs,
            config.cache.max_entries,
        );
        self.pool.sweep().await;
        let report = ReloadReport {
            ok: true,
            bind: config.server.bind.clone(),
            providers: config.enabled_providers().len(),
            proxy_sources: config.egress.sources.len(),
            rpm_per_egress: config.routing.rpm_per_egress,
            cache_enabled: config.cache.enabled,
        };
        *self.config.write().await = Arc::new(config);
        Ok(report)
    }

    /// Refresh proxy lists and the model catalog concurrently.
    ///
    /// Concurrent callers collapse into the cycle that is already running:
    /// they wait for it and receive the same report instead of a zeroed one.
    pub async fn refresh_all(&self) -> RefreshReport {
        let waiter = {
            let mut state = self.refresh_state.lock().await;
            if state.running {
                let (sender, receiver) = oneshot::channel();
                state.waiters.push(sender);
                Some(receiver)
            } else {
                state.running = true;
                None
            }
        };

        if let Some(receiver) = waiter {
            return receiver.await.unwrap_or_default();
        }

        let (proxies, models) = match AssertUnwindSafe(async {
            tokio::join!(self.refresh_proxies(), self.refresh_catalog())
        })
        .catch_unwind()
        .await
        {
            Ok(result) => result,
            Err(payload) => {
                // A panicking cycle must still release the waiters, otherwise
                // every later refresh would hang forever.
                tracing::error!(panic = ?payload, "refresh cycle panicked");
                ((0, 0, 0), 0)
            }
        };
        let report = RefreshReport {
            proxies: proxies.0,
            sources_ok: proxies.1,
            sources_failed: proxies.2,
            models,
            verified_proxies: self.pool.verified_count().await,
        };

        let mut state = self.refresh_state.lock().await;
        state.running = false;
        for waiter in state.waiters.drain(..) {
            let _ = waiter.send(report);
        }
        report
    }

    async fn refresh_catalog(&self) -> usize {
        let config = self.config().await;
        let client = self.egress.read().await.direct();
        let models = self.catalog.refresh(&config, &client).await;
        self.metrics.catalog_refreshed();
        self.last_catalog_refresh.store(unix_now(), Ordering::Relaxed);
        models
    }

    async fn refresh_proxies(&self) -> (usize, usize, usize) {
        let config = self.config().await;
        let client = self.egress.read().await.direct();
        let sources: Vec<String> = config
            .egress
            .sources
            .iter()
            .take(MAX_SOURCES)
            .cloned()
            .collect();
        let fetches = sources.into_iter().map(|source| {
            let client = client.clone();
            async move {
                let body = fetch_text(&client, &source).await;
                (source, body)
            }
        });
        let results = join_all(fetches).await;

        let mut sources_ok = 0;
        let mut sources_failed = 0;
        let mut loaded = 0;
        for (source, body) in results {
            match body {
                Ok(text) => {
                    sources_ok += 1;
                    loaded += self.pool.ingest(&text, &source).await;
                }
                Err(err) => {
                    sources_failed += 1;
                    tracing::debug!(source = %source, error = %err, "proxy list unavailable");
                }
            }
        }
        self.pool.sweep().await;
        self.metrics.proxies_refreshed(loaded);
        if loaded > 0 {
            self.last_pool_refresh.store(unix_now(), Ordering::Relaxed);
        }
        (self.pool.len().await, sources_ok, sources_failed)
    }

    /// Start the refresh loop. The first cycle runs immediately so the pool is
    /// populated before the first client request, and the first verification
    /// cycle runs right after it so only live endpoints can be leased.
    pub fn spawn_background(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let Some(app) = weak.upgrade() else {
                return;
            };
            let config = app.config().await;
            let interval = config.egress.refresh_secs;
            let probe_interval = config.egress.probe_interval_secs;
            drop(config);

            let report = app.refresh_all().await;
            tracing::info!(
                proxies = report.proxies,
                verified_proxies = report.verified_proxies,
                models = report.models,
                sources_ok = report.sources_ok,
                sources_failed = report.sources_failed,
                "initial refresh"
            );
            let probe = probe_sweep(&app).await;
            tracing::info!(
                probed = probe.probed,
                verified = probe.verified,
                failed = probe.failed,
                "initial proxy verification"
            );
            drop(app);

            if interval > 0 {
                tokio::spawn(refresh_loop(weak.clone(), interval));
            }
            if probe_interval > 0 {
                tokio::spawn(probe_loop(weak, probe_interval));
            }
        });
    }
}

/// Probe the pool until every entry has been checked once.
///
/// One batch is not a sweep: the pool holds thousands of entries and the
/// alive ones are a fraction of a percent, so the cycle keeps going until
/// there is nothing left to probe.
async fn probe_sweep(app: &Arc<App>) -> crate::probe::ProbeReport {
    let mut total = crate::probe::ProbeReport::default();
    for _ in 0..MAX_PROBE_BATCHES {
        let report = crate::probe::verify_cycle(app).await;
        let probed = report.probed;
        total.probed += report.probed;
        total.verified += report.verified;
        total.failed += report.failed;
        if probed == 0 {
            break;
        }
    }
    total
}

/// Refresh the proxy lists and the catalog on a fixed interval.
async fn refresh_loop(weak: Weak<App>, interval: u64) {
    let mut ticker = tokio::time::interval(Duration::from_secs(interval.max(30)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await;
    loop {
        ticker.tick().await;
        let Some(app) = weak.upgrade() else {
            break;
        };
        let report = app.refresh_all().await;
        tracing::debug!(
            proxies = report.proxies,
            verified_proxies = report.verified_proxies,
            models = report.models,
            "refresh"
        );
    }
}

/// Re-prove proxy liveness on a fixed interval.
async fn probe_loop(weak: Weak<App>, interval: u64) {
    let mut ticker = tokio::time::interval(Duration::from_secs(interval.max(30)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await;
    loop {
        ticker.tick().await;
        let Some(app) = weak.upgrade() else {
            break;
        };
        let report = probe_sweep(&app).await;
        tracing::debug!(
            probed = report.probed,
            verified = report.verified,
            failed = report.failed,
            "proxy verification"
        );
    }
}

async fn fetch_text(client: &reqwest::Client, url: &str) -> Result<String> {
    let response = client
        .get(url)
        .timeout(Duration::from_secs(20))
        .header(
            reqwest::header::ACCEPT,
            "text/plain, application/json, */*",
        )
        .send()
        .await?;
    let status = response.status();
    if !status.is_success() {
        return Err(Error::Upstream {
            status: status.as_u16(),
            message: format!("proxy list {url}"),
        });
    }
    let bytes = read_limited(response, MAX_LIST_BYTES).await?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

/// Read a response body, refusing anything larger than `limit`.
pub async fn read_limited(response: reqwest::Response, limit: usize) -> Result<Bytes> {
    if let Some(length) = response.content_length() {
        if length > limit as u64 {
            return Err(Error::Upstream {
                status: 502,
                message: format!("upstream body {length} bytes exceeds {limit}"),
            });
        }
    }
    let mut buffer = BytesMut::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if buffer.len() + chunk.len() > limit {
            return Err(Error::Upstream {
                status: 502,
                message: format!("upstream body exceeds {limit} bytes"),
            });
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(buffer.freeze())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn new_app_is_ready_with_direct_egress() {
        let app = App::new(Config::default(), PathBuf::from("freeflow.toml"))
            .await
            .expect("app");
        assert!(app.ready().await);
        assert_eq!(app.version(), env!("CARGO_PKG_VERSION"));
        assert!(app.uptime() < 60);
        // The bootstrap table has to carry the routes that answer without a
        // live listing, so it is asserted by content, not by a count.
        let ids: Vec<String> = app
            .catalog
            .snapshot()
            .into_iter()
            .map(|model| model.id)
            .collect();
        // OpenCode-only default: the bootstrap has to carry a Zen route that
        // answers without a live listing.
        assert!(ids.iter().any(|id| id.contains("big-pickle")), "{ids:?}");
    }

    #[tokio::test]
    async fn reload_rejects_broken_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("freeflow.toml");
        std::fs::write(&path, "server = 0\n").expect("write");
        let app = App::new(Config::default(), path).await.expect("app");
        assert!(app.reload().await.is_err());
    }
}
