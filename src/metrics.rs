//! Lock-free counters and Prometheus exposition.
//!
//! Every counter is a relaxed atomic: exact totals are not worth a cache line
//! bouncing between worker threads. Gauges that require a lock (pool size,
//! cache entries) are read by the caller and passed to [`Metrics::render`].

use std::sync::atomic::{AtomicU64, Ordering};

use serde::Serialize;

/// Runtime counters for one process.
#[derive(Debug, Default)]
pub struct Metrics {
    requests_total: AtomicU64,
    requests_ok: AtomicU64,
    requests_failed: AtomicU64,
    upstream_attempts: AtomicU64,
    upstream_ok: AtomicU64,
    upstream_rate_limited: AtomicU64,
    upstream_server_errors: AtomicU64,
    upstream_errors: AtomicU64,
    rotations: AtomicU64,
    model_switches: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    cache_stores: AtomicU64,
    coalesced: AtomicU64,
    streams_committed: AtomicU64,
    direct_attempts: AtomicU64,
    proxy_attempts: AtomicU64,
    bytes_upstream: AtomicU64,
    bytes_client: AtomicU64,
    proxy_refreshes: AtomicU64,
    proxies_loaded: AtomicU64,
    catalog_refreshes: AtomicU64,
    proxy_probe_ok: AtomicU64,
    proxy_probe_fail: AtomicU64,
    proxy_transport_errors: AtomicU64,
}

/// JSON view used by `/admin/stats`.
#[derive(Debug, Clone, Serialize)]
pub struct MetricsSnapshot {
    /// Client requests received.
    pub requests_total: u64,
    /// Requests that produced a response.
    pub requests_ok: u64,
    /// Requests that ended in a gateway error.
    pub requests_failed: u64,
    /// Upstream HTTP attempts.
    pub upstream_attempts: u64,
    /// Successful upstream attempts.
    pub upstream_ok: u64,
    /// Upstream `429` answers.
    pub upstream_rate_limited: u64,
    /// Upstream `5xx` answers.
    pub upstream_server_errors: u64,
    /// Upstream transport errors.
    pub upstream_errors: u64,
    /// Egress rotations after a retryable failure.
    pub rotations: u64,
    /// Candidate model switches.
    pub model_switches: u64,
    /// Cache hits.
    pub cache_hits: u64,
    /// Cache misses.
    pub cache_misses: u64,
    /// Cache stores.
    pub cache_stores: u64,
    /// Followers that waited on an in-flight request.
    pub coalesced: u64,
    /// Streams committed to a client after the first upstream chunk.
    pub streams_committed: u64,
    /// Attempts sent directly, without a proxy.
    pub direct_attempts: u64,
    /// Attempts sent through a proxy.
    pub proxy_attempts: u64,
    /// Bytes read from upstreams.
    pub bytes_upstream: u64,
    /// Bytes written to clients.
    pub bytes_client: u64,
    /// Proxy list refreshes.
    pub proxy_refreshes: u64,
    /// Proxy entries loaded across all refreshes.
    pub proxies_loaded: u64,
    /// Catalog refreshes.
    pub catalog_refreshes: u64,
    /// Proxy liveness probes that succeeded.
    pub proxy_probe_ok: u64,
    /// Proxy liveness probes that failed.
    pub proxy_probe_fail: u64,
    /// Attempts that died in the transport layer on a proxy.
    pub proxy_transport_errors: u64,
}

impl Metrics {
    /// Empty counter set.
    pub fn new() -> Self {
        Self::default()
    }

    fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn add(counter: &AtomicU64, value: u64) {
        counter.fetch_add(value, Ordering::Relaxed);
    }

    /// One client request started.
    pub fn request_started(&self) {
        Self::inc(&self.requests_total);
    }

    /// One client request finished with a response.
    pub fn request_ok(&self) {
        Self::inc(&self.requests_ok);
    }

    /// One client request ended in an error.
    pub fn request_failed(&self) {
        Self::inc(&self.requests_failed);
    }

    /// One upstream attempt started.
    pub fn attempt(&self) {
        Self::inc(&self.upstream_attempts);
    }

    /// One upstream attempt succeeded.
    pub fn attempt_ok(&self) {
        Self::inc(&self.upstream_ok);
    }

    /// Upstream answered `429`.
    pub fn rate_limited(&self) {
        Self::inc(&self.upstream_rate_limited);
    }

    /// Upstream answered `5xx`.
    pub fn server_error(&self) {
        Self::inc(&self.upstream_server_errors);
    }

    /// Upstream transport or protocol failure.
    pub fn upstream_error(&self) {
        Self::inc(&self.upstream_errors);
    }

    /// The next attempt used a different egress.
    pub fn rotation(&self) {
        Self::inc(&self.rotations);
    }

    /// The next attempt used a different model.
    pub fn model_switch(&self) {
        Self::inc(&self.model_switches);
    }

    /// A cached completion was served.
    pub fn cache_hit(&self) {
        Self::inc(&self.cache_hits);
    }

    /// No usable cached completion existed.
    pub fn cache_miss(&self) {
        Self::inc(&self.cache_misses);
    }

    /// A completion was stored in the cache.
    pub fn cache_store(&self) {
        Self::inc(&self.cache_stores);
    }

    /// A follower joined an in-flight request.
    pub fn coalesce(&self) {
        Self::inc(&self.coalesced);
    }

    /// A stream was committed after the first upstream chunk.
    pub fn stream_committed(&self) {
        Self::inc(&self.streams_committed);
    }

    /// An attempt went out directly.
    pub fn direct_attempt(&self) {
        Self::inc(&self.direct_attempts);
    }

    /// An attempt went out through a proxy.
    pub fn proxy_attempt(&self) {
        Self::inc(&self.proxy_attempts);
    }

    /// Bytes read from an upstream.
    pub fn add_upstream_bytes(&self, value: u64) {
        Self::add(&self.bytes_upstream, value);
    }

    /// Bytes written to a client.
    pub fn add_client_bytes(&self, value: u64) {
        Self::add(&self.bytes_client, value);
    }

    /// Proxy lists were refreshed.
    pub fn proxies_refreshed(&self, loaded: usize) {
        Self::inc(&self.proxy_refreshes);
        Self::add(&self.proxies_loaded, loaded as u64);
    }

    /// The model catalog was refreshed.
    pub fn catalog_refreshed(&self) {
        Self::inc(&self.catalog_refreshes);
    }

    /// One proxy answered a liveness probe.
    pub fn proxy_probe_ok(&self) {
        Self::inc(&self.proxy_probe_ok);
    }

    /// One proxy failed a liveness probe.
    pub fn proxy_probe_fail(&self) {
        Self::inc(&self.proxy_probe_fail);
    }

    /// One attempt died in the transport layer on a proxy.
    pub fn proxy_transport_error(&self) {
        Self::inc(&self.proxy_transport_errors);
    }

    /// Copy of every counter.
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            requests_total: self.requests_total.load(Ordering::Relaxed),
            requests_ok: self.requests_ok.load(Ordering::Relaxed),
            requests_failed: self.requests_failed.load(Ordering::Relaxed),
            upstream_attempts: self.upstream_attempts.load(Ordering::Relaxed),
            upstream_ok: self.upstream_ok.load(Ordering::Relaxed),
            upstream_rate_limited: self.upstream_rate_limited.load(Ordering::Relaxed),
            upstream_server_errors: self.upstream_server_errors.load(Ordering::Relaxed),
            upstream_errors: self.upstream_errors.load(Ordering::Relaxed),
            rotations: self.rotations.load(Ordering::Relaxed),
            model_switches: self.model_switches.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            cache_stores: self.cache_stores.load(Ordering::Relaxed),
            coalesced: self.coalesced.load(Ordering::Relaxed),
            streams_committed: self.streams_committed.load(Ordering::Relaxed),
            direct_attempts: self.direct_attempts.load(Ordering::Relaxed),
            proxy_attempts: self.proxy_attempts.load(Ordering::Relaxed),
            bytes_upstream: self.bytes_upstream.load(Ordering::Relaxed),
            bytes_client: self.bytes_client.load(Ordering::Relaxed),
            proxy_refreshes: self.proxy_refreshes.load(Ordering::Relaxed),
            proxies_loaded: self.proxies_loaded.load(Ordering::Relaxed),
            catalog_refreshes: self.catalog_refreshes.load(Ordering::Relaxed),
            proxy_probe_ok: self.proxy_probe_ok.load(Ordering::Relaxed),
            proxy_probe_fail: self.proxy_probe_fail.load(Ordering::Relaxed),
            proxy_transport_errors: self.proxy_transport_errors.load(Ordering::Relaxed),
        }
    }

    /// Render counters plus caller-provided gauges as Prometheus text.
    ///
    /// Gauge names must be unique; the caller owns their help strings.
    pub fn render(&self, version: &str, gauges: &[(&str, &str, u64)]) -> String {
        let counters: [(&str, &str, u64); 25] = [
            (
                "freeflow_requests_total",
                "Client requests received",
                self.requests_total.load(Ordering::Relaxed),
            ),
            (
                "freeflow_requests_ok_total",
                "Client requests answered",
                self.requests_ok.load(Ordering::Relaxed),
            ),
            (
                "freeflow_requests_failed_total",
                "Client requests that ended in an error",
                self.requests_failed.load(Ordering::Relaxed),
            ),
            (
                "freeflow_upstream_attempts_total",
                "Upstream HTTP attempts",
                self.upstream_attempts.load(Ordering::Relaxed),
            ),
            (
                "freeflow_upstream_ok_total",
                "Successful upstream HTTP attempts",
                self.upstream_ok.load(Ordering::Relaxed),
            ),
            (
                "freeflow_upstream_rate_limited_total",
                "Upstream 429 answers",
                self.upstream_rate_limited.load(Ordering::Relaxed),
            ),
            (
                "freeflow_upstream_server_errors_total",
                "Upstream 5xx answers",
                self.upstream_server_errors.load(Ordering::Relaxed),
            ),
            (
                "freeflow_upstream_errors_total",
                "Upstream transport failures",
                self.upstream_errors.load(Ordering::Relaxed),
            ),
            (
                "freeflow_egress_rotations_total",
                "Attempts moved to another egress after a failure",
                self.rotations.load(Ordering::Relaxed),
            ),
            (
                "freeflow_model_switches_total",
                "Attempts moved to another candidate model",
                self.model_switches.load(Ordering::Relaxed),
            ),
            (
                "freeflow_cache_hits_total",
                "Cached completions served",
                self.cache_hits.load(Ordering::Relaxed),
            ),
            (
                "freeflow_cache_misses_total",
                "Requests without a cached completion",
                self.cache_misses.load(Ordering::Relaxed),
            ),
            (
                "freeflow_cache_stores_total",
                "Completions written to the cache",
                self.cache_stores.load(Ordering::Relaxed),
            ),
            (
                "freeflow_coalesced_total",
                "Followers served by an in-flight request",
                self.coalesced.load(Ordering::Relaxed),
            ),
            (
                "freeflow_streams_committed_total",
                "Streams committed after the first chunk",
                self.streams_committed.load(Ordering::Relaxed),
            ),
            (
                "freeflow_direct_attempts_total",
                "Attempts sent without a proxy",
                self.direct_attempts.load(Ordering::Relaxed),
            ),
            (
                "freeflow_proxy_attempts_total",
                "Attempts sent through a proxy",
                self.proxy_attempts.load(Ordering::Relaxed),
            ),
            (
                "freeflow_bytes_upstream_total",
                "Bytes read from upstreams",
                self.bytes_upstream.load(Ordering::Relaxed),
            ),
            (
                "freeflow_bytes_client_total",
                "Bytes written to clients",
                self.bytes_client.load(Ordering::Relaxed),
            ),
            (
                "freeflow_proxy_refreshes_total",
                "Proxy list refreshes",
                self.proxy_refreshes.load(Ordering::Relaxed),
            ),
            (
                "freeflow_proxies_loaded_total",
                "Proxy entries loaded across refreshes",
                self.proxies_loaded.load(Ordering::Relaxed),
            ),
            (
                "freeflow_catalog_refreshes_total",
                "Model catalog refreshes",
                self.catalog_refreshes.load(Ordering::Relaxed),
            ),
            (
                "freeflow_proxy_probe_ok_total",
                "Proxy liveness probes that succeeded",
                self.proxy_probe_ok.load(Ordering::Relaxed),
            ),
            (
                "freeflow_proxy_probe_fail_total",
                "Proxy liveness probes that failed",
                self.proxy_probe_fail.load(Ordering::Relaxed),
            ),
            (
                "freeflow_proxy_transport_errors_total",
                "Attempts that died in the transport layer on a proxy",
                self.proxy_transport_errors.load(Ordering::Relaxed),
            ),
        ];

        let mut out = String::with_capacity(4_096);
        out.push_str("# HELP freeflow_info Build information\n");
        out.push_str("# TYPE freeflow_info gauge\n");
        out.push_str(&format!("freeflow_info{{version=\"{version}\"}} 1\n"));

        for (name, help, value) in counters {
            out.push_str(&format!("# HELP {name} {help}\n"));
            out.push_str(&format!("# TYPE {name} counter\n"));
            out.push_str(&format!("{name} {value}\n"));
        }
        for (name, help, value) in gauges {
            out.push_str(&format!("# HELP {name} {help}\n"));
            out.push_str(&format!("# TYPE {name} gauge\n"));
            out.push_str(&format!("{name} {value}\n"));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_accumulate() {
        let metrics = Metrics::new();
        metrics.request_started();
        metrics.request_started();
        metrics.request_ok();
        metrics.add_upstream_bytes(1_024);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.requests_total, 2);
        assert_eq!(snapshot.requests_ok, 1);
        assert_eq!(snapshot.bytes_upstream, 1_024);
    }

    #[test]
    fn render_has_help_and_type_lines() {
        let metrics = Metrics::new();
        metrics.request_started();
        let text = metrics.render("9.9.9", &[("freeflow_pool_proxies", "Pool size", 3)]);
        assert!(text.contains("# TYPE freeflow_requests_total counter"));
        assert!(text.contains("freeflow_requests_total 1"));
        assert!(text.contains("freeflow_info{version=\"9.9.9\"} 1"));
        assert!(text.contains("freeflow_pool_proxies 3"));
    }
}
