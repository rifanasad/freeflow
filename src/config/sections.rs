//! The configuration sections: listener, routing, egress pool and cache.

use serde::{Deserialize, Serialize};

/// HTTP listener behaviour.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct ServerConfig {
    /// Address to bind. Loopback by default so the gateway is not exposed.
    pub bind: String,
    /// Optional bearer token required by `/admin/*`.
    pub admin_token: String,
    /// Largest accepted request body.
    pub max_body_bytes: usize,
    /// Largest accepted upstream body for non-streaming replies.
    pub max_response_bytes: usize,
    /// Total wall-clock budget for one client request, across all attempts.
    pub request_timeout_secs: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:8790".to_string(),
            admin_token: String::new(),
            max_body_bytes: 8 * 1024 * 1024,
            max_response_bytes: 32 * 1024 * 1024,
            request_timeout_secs: 180,
        }
    }
}

/// How a requested model id becomes a list of attempts.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct RoutingConfig {
    /// Explicit order for the `auto` virtual model. Empty means catalog order.
    pub auto_chain: Vec<String>,
    /// Fall through to other free models when the requested one is exhausted.
    pub allow_fallback: bool,
    /// Upper bound on candidate models tried for one client request.
    ///
    /// Large enough that the whole default catalog stays reachable: when the
    /// primary free tier is exhausted the ladder must still fall through to
    /// the other providers instead of stopping at the cap.
    pub max_candidates: usize,
    /// Attempts per candidate model, each on a different egress when possible.
    pub attempts_per_model: u32,
    /// Retries on the same egress before rotating, when the pool is tiny.
    pub attempts_per_egress: u32,
    /// Base backoff between attempts.
    pub backoff_ms: u64,
    /// Cap on backoff after exponential growth.
    pub max_backoff_ms: u64,
    /// Requests per minute allowed per egress endpoint.
    pub rpm_per_egress: u32,
    /// Window in which transport failures are retried on the same candidate.
    ///
    /// A mobile network drops routes for a few seconds at a time; failing the
    /// client on the first `No route to host` turns a blip into an outage.
    /// Zero disables the retry window.
    pub transport_retry_secs: u64,
}

impl Default for RoutingConfig {
    fn default() -> Self {
        Self {
            auto_chain: Vec::new(),
            allow_fallback: true,
            max_candidates: 16,
            attempts_per_model: 3,
            attempts_per_egress: 1,
            backoff_ms: 120,
            max_backoff_ms: 2_000,
            rpm_per_egress: 120,
            transport_retry_secs: 60,
        }
    }
}

/// Free proxy pool behaviour.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct EgressConfig {
    /// Send the request directly when the pool has nothing usable.
    pub direct: bool,
    /// Remote lists of proxies. Text, JSON arrays and JSON envelopes are accepted.
    pub sources: Vec<String>,
    /// Seconds between background pool refreshes. Zero disables the refresher.
    pub refresh_secs: u64,
    /// Upper bound on retained proxies.
    pub max_proxies: usize,
    /// Concurrent requests allowed through one proxy.
    pub per_proxy_concurrency: u32,
    /// How long a proxy rests after `max_failures` consecutive failures.
    pub cooldown_secs: u64,
    /// Consecutive failures before a proxy rests.
    pub max_failures: u32,
    /// Connect timeout for one upstream attempt.
    pub connect_timeout_secs: u64,
    /// Read timeout for one upstream attempt, before the streaming commit.
    pub attempt_timeout_secs: u64,
    /// Refuse to start an attempt when fewer than this many proxies are usable.
    pub min_available: usize,
    /// URL used to verify that a proxy really carries traffic. Empty disables
    /// verification, and every proxy is then leased without a probe.
    pub probe_url: String,
    /// URLs used to verify a proxy. A proxy counts as alive when any of them
    /// answers, so one unreachable origin cannot empty the pool.
    pub probe_urls: Vec<String>,
    /// Consecutive failed probes before an endpoint is parked. One failed
    /// probe on a flaky line is not proof that the endpoint is dead.
    pub probe_max_failures: u32,
    /// Seconds after which a probe result goes stale and the endpoint is
    /// probed again.
    pub probe_stale_secs: u64,
    /// Maximum number of proxies probed at the same time.
    pub probe_concurrency: usize,
    /// Budget for one proxy probe, connect plus response.
    pub probe_timeout_secs: u64,
    /// Proxies probed per verification cycle.
    pub probe_batch: usize,
    /// Seconds between verification cycles. Zero disables the periodic cycle.
    pub probe_interval_secs: u64,
    /// Only lease proxies that passed a probe.
    pub require_verified: bool,
}

impl Default for EgressConfig {
    fn default() -> Self {
        Self {
            direct: true,
            sources: vec![
                "https://tiprouter.my.id/api/proxies?page=1&limit=10000".to_string(),
                "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt"
                    .to_string(),
                "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/all.txt"
                    .to_string(),
            ],
            refresh_secs: 180,
            max_proxies: 2_500,
            per_proxy_concurrency: 4,
            cooldown_secs: 90,
            max_failures: 3,
            connect_timeout_secs: 6,
            attempt_timeout_secs: 90,
            min_available: 1,
            probe_url: String::new(),
            probe_urls: vec![
                "https://api.kilo.ai/api/gateway/models".to_string(),
                "https://www.google.com/generate_204".to_string(),
                "https://icanhazip.com".to_string(),
            ],
            probe_max_failures: 3,
            probe_stale_secs: 300,
            probe_concurrency: 32,
            probe_timeout_secs: 5,
            probe_batch: 400,
            probe_interval_secs: 120,
            require_verified: true,
        }
    }
}

impl EgressConfig {
    /// URLs a probe may use, in order, without duplicates.
    ///
    /// The legacy single `probe_url` is kept as the last entry, so a config
    /// file written for the older layout still works.
    pub fn probe_targets(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for url in self.probe_urls.iter().chain(std::iter::once(&self.probe_url)) {
            let trimmed = url.trim();
            if trimmed.is_empty() {
                continue;
            }
            if !out.iter().any(|existing| existing == trimmed) {
                out.push(trimmed.to_string());
            }
        }
        out
    }
}

/// Cache and coalescing behaviour.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct CacheConfig {
    /// Cache non-streaming completions.
    pub enabled: bool,
    /// Lifetime of a cached completion.
    pub ttl_secs: u64,
    /// Maximum retained completions before eviction.
    pub max_entries: usize,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            ttl_secs: 60,
            max_entries: 256,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_targets_keep_the_legacy_url_last_and_drop_duplicates() {
        let egress = EgressConfig {
            probe_urls: vec![
                "https://a.example/head".to_string(),
                "https://a.example/head".to_string(),
            ],
            probe_url: "https://legacy.example/head".to_string(),
            ..Default::default()
        };
        let targets = egress.probe_targets();
        assert_eq!(
            targets,
            vec![
                "https://a.example/head".to_string(),
                "https://legacy.example/head".to_string(),
            ]
        );
    }
}