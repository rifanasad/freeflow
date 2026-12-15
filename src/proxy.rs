//! Free proxy discovery, scoring and rotation.
//!
//! A proxy is kept alive by traffic, not by a separate probe loop: every
//! attempt reports success or failure, and the scheduler prefers endpoints
//! with spare concurrency and a low latency estimate. Endpoints that fail
//! repeatedly rest for a cooldown and then rejoin the pool, which matters
//! because free lists are noisy and mostly transient.

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tokio::sync::RwLock;
use url::Url;

use crate::config::EgressConfig;
use crate::model::unix_now;

/// Transport a proxy speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProxyScheme {
    /// Plain HTTP proxy: absolute-form requests and `CONNECT`.
    Http,
    /// TLS to the proxy itself, then HTTP semantics.
    Https,
    /// SOCKS5 with optional username/password.
    Socks5,
}

impl ProxyScheme {
    /// Scheme as written in a URL.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
            Self::Socks5 => "socks5",
        }
    }

    /// Parse a scheme alias. `socks5h` resolves DNS at the proxy, which is
    /// what we want: local DNS for a free proxy leaks the target.
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "http" | "http-proxy" => Some(Self::Http),
            "https" => Some(Self::Https),
            "socks5" | "socks5h" | "socks" => Some(Self::Socks5),
            _ => None,
        }
    }

    /// Default port when the list omits one.
    pub fn default_port(self) -> u16 {
        match self {
            Self::Http => 8080,
            Self::Https => 443,
            Self::Socks5 => 1080,
        }
    }
}

/// A proxy address before it enters the pool.
#[derive(Debug, Clone)]
pub struct ProxySpec {
    /// Transport.
    pub scheme: ProxyScheme,
    /// Hostname or IP literal, without brackets.
    pub host: String,
    /// TCP port.
    pub port: u16,
    /// Optional username.
    pub username: Option<String>,
    /// Optional password.
    pub password: Option<String>,
    /// Where the entry came from, for diagnostics.
    pub source: String,
}

impl ProxySpec {
    /// Stable identity used for deduplication.
    pub fn key(&self) -> String {
        format!("{}://{}:{}", self.scheme.as_str(), self.host, self.port)
    }

    /// URL without credentials, safe to log and serve.
    pub fn redacted(&self) -> String {
        self.key()
    }

    /// Full URL handed to `reqwest`, including credentials when present.
    pub fn to_url(&self) -> Option<String> {
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        let scheme = match self.scheme {
            ProxyScheme::Socks5 => "socks5h",
            other => other.as_str(),
        };
        let mut url = Url::parse(&format!("{scheme}://{host}:{}", self.port)).ok()?;
        if let Some(username) = &self.username {
            url.set_username(username).ok()?;
        }
        if let Some(password) = &self.password {
            url.set_password(Some(password)).ok()?;
        }
        Some(url.to_string())
    }
}

/// Pool-wide limits, refreshed when configuration reloads.
#[derive(Debug, Clone, Copy)]
pub struct PoolLimits {
    /// Maximum retained proxies.
    pub max_proxies: usize,
    /// Concurrent attempts per proxy.
    pub per_proxy_concurrency: u32,
    /// Rest duration after repeated failures.
    pub cooldown_secs: u64,
    /// Consecutive failures before resting.
    pub max_failures: u32,
    /// Only verified proxies may be leased.
    pub require_verified: bool,
}

impl From<&EgressConfig> for PoolLimits {
    fn from(config: &EgressConfig) -> Self {
        Self {
            max_proxies: config.max_proxies.max(1),
            per_proxy_concurrency: config.per_proxy_concurrency.max(1),
            cooldown_secs: config.cooldown_secs,
            max_failures: config.max_failures.max(1),
            require_verified: config.require_verified,
        }
    }
}

/// A pooled proxy plus its live health counters.
#[derive(Debug)]
pub struct ProxyEntry {
    spec: ProxySpec,
    failures: AtomicU32,
    successes: AtomicU64,
    latency_ms: AtomicU64,
    cooldown_until: AtomicU64,
    inflight: AtomicU32,
    verified: AtomicBool,
    verified_at: AtomicU64,
    probe_latency_ms: AtomicU64,
    /// Consecutive failed probes since the last successful one.
    probe_failures: AtomicU32,
    /// Unix timestamp of the last probe, successful or not.
    last_probe_at: AtomicU64,
}

impl ProxyEntry {
    fn new(spec: ProxySpec) -> Self {
        Self {
            spec,
            failures: AtomicU32::new(0),
            successes: AtomicU64::new(0),
            latency_ms: AtomicU64::new(0),
            cooldown_until: AtomicU64::new(0),
            inflight: AtomicU32::new(0),
            verified: AtomicBool::new(false),
            verified_at: AtomicU64::new(0),
            probe_latency_ms: AtomicU64::new(0),
            probe_failures: AtomicU32::new(0),
            last_probe_at: AtomicU64::new(0),
        }
    }

    /// Dedup key and metric label.
    pub fn key(&self) -> String {
        self.spec.key()
    }

    /// Redacted address.
    pub fn redacted(&self) -> String {
        self.spec.redacted()
    }

    /// Connection URL for the HTTP client.
    pub fn to_url(&self) -> Option<String> {
        self.spec.to_url()
    }

    /// Observed round-trip estimate in milliseconds, zero when unknown.
    pub fn latency_ms(&self) -> u64 {
        self.latency_ms.load(Ordering::Relaxed)
    }

    /// Consecutive failures recorded so far.
    pub fn failures(&self) -> u32 {
        self.failures.load(Ordering::Relaxed)
    }

    /// Lifetime successful attempts.
    pub fn successes(&self) -> u64 {
        self.successes.load(Ordering::Relaxed)
    }

    /// Attempts currently using this proxy.
    pub fn inflight(&self) -> u32 {
        self.inflight.load(Ordering::Relaxed)
    }

    /// Remaining cooldown in seconds, zero when the proxy is usable.
    pub fn cooling_secs(&self, now: u64) -> u64 {
        self.cooldown_until.load(Ordering::Relaxed).saturating_sub(now)
    }

    /// Whether the endpoint passed a liveness probe.
    pub fn verified(&self) -> bool {
        self.verified.load(Ordering::Relaxed)
    }

    /// Unix timestamp of the last successful probe, zero when never probed.
    pub fn verified_at(&self) -> u64 {
        self.verified_at.load(Ordering::Relaxed)
    }

    /// Round-trip time measured by the last probe, in milliseconds.
    pub fn probe_latency_ms(&self) -> u64 {
        self.probe_latency_ms.load(Ordering::Relaxed)
    }

    /// Consecutive failed probes since the last successful one.
    pub fn probe_failures(&self) -> u32 {
        self.probe_failures.load(Ordering::Relaxed)
    }

    /// Unix timestamp of the last probe, successful or not.
    pub fn last_probe_at(&self) -> u64 {
        self.last_probe_at.load(Ordering::Relaxed)
    }

    fn available(&self, now: u64, limits: PoolLimits) -> bool {
        let cooldown = self.cooldown_until.load(Ordering::Relaxed);
        if cooldown > now {
            return false;
        }
        if self.failures.load(Ordering::Relaxed) >= limits.max_failures {
            return false;
        }
        if limits.require_verified && !self.verified() {
            return false;
        }
        self.inflight.load(Ordering::Relaxed) < limits.per_proxy_concurrency
    }

    /// Record a successful probe: the endpoint carries traffic again.
    fn mark_verified(&self, latency_ms: u64) {
        self.verified.store(true, Ordering::Relaxed);
        self.verified_at.store(unix_now(), Ordering::Relaxed);
        self.probe_latency_ms.store(latency_ms, Ordering::Relaxed);
        self.probe_failures.store(0, Ordering::Relaxed);
        self.last_probe_at.store(unix_now(), Ordering::Relaxed);
        self.failures.store(0, Ordering::Relaxed);
        self.cooldown_until.store(0, Ordering::Relaxed);
    }

    /// Record a failed probe.
    ///
    /// A single failed probe does not kill the endpoint: mobile lines drop
    /// routes and free proxies answer one request in three. The entry is
    /// parked and loses its verified flag only after `max_failures`
    /// consecutive failures.
    fn note_probe_failure(&self, cooldown_secs: u64, max_failures: u32) {
        self.last_probe_at.store(unix_now(), Ordering::Relaxed);
        let failures = self.probe_failures.fetch_add(1, Ordering::Relaxed) + 1;
        if failures >= max_failures.max(1) {
            self.mark_unverified(cooldown_secs);
        }
    }

    /// Record a failed probe as fatal: the endpoint is dead until it passes
    /// another one.
    fn mark_unverified(&self, cooldown_secs: u64) {
        self.verified.store(false, Ordering::Relaxed);
        self.verified_at.store(0, Ordering::Relaxed);
        self.probe_failures.store(0, Ordering::Relaxed);
        self.last_probe_at.store(unix_now(), Ordering::Relaxed);
        self.failures.store(u32::MAX, Ordering::Relaxed);
        let until = unix_now().saturating_add(cooldown_secs);
        self.cooldown_until.store(until, Ordering::Relaxed);
    }

    fn note_success(&self, latency: Duration) {
        self.failures.store(0, Ordering::Relaxed);
        self.successes.fetch_add(1, Ordering::Relaxed);
        let observed = latency.as_millis().min(u64::MAX as u128) as u64;
        let previous = self.latency_ms.load(Ordering::Relaxed);
        let blended = if previous == 0 {
            observed
        } else {
            (previous * 3 + observed) / 4
        };
        self.latency_ms.store(blended, Ordering::Relaxed);
    }

    fn note_failure(&self, cooldown_secs: u64, max_failures: u32) {
        let failures = self.failures.fetch_add(1, Ordering::Relaxed) + 1;
        if failures >= max_failures {
            let until = unix_now().saturating_add(cooldown_secs);
            self.cooldown_until.store(until, Ordering::Relaxed);
        }
    }

    fn note_hard_failure(&self, cooldown_secs: u64) {
        self.failures.store(u32::MAX, Ordering::Relaxed);
        let until = unix_now().saturating_add(cooldown_secs);
        self.cooldown_until.store(until, Ordering::Relaxed);
    }

    fn snapshot(&self, now: u64) -> ProxyStat {
        let cooldown = self.cooldown_until.load(Ordering::Relaxed);
        ProxyStat {
            proxy: self.redacted(),
            source: self.spec.source.clone(),
            successes: self.successes.load(Ordering::Relaxed),
            failures: self.failures.load(Ordering::Relaxed),
            latency_ms: self.latency_ms.load(Ordering::Relaxed),
            inflight: self.inflight.load(Ordering::Relaxed),
            cooling_secs: cooldown.saturating_sub(now),
        }
    }
}

/// JSON view of one proxy's health.
#[derive(Debug, Clone, Serialize)]
pub struct ProxyStat {
    /// Redacted address.
    pub proxy: String,
    /// List it came from.
    pub source: String,
    /// Successful attempts.
    pub successes: u64,
    /// Consecutive failures.
    pub failures: u32,
    /// Blended latency estimate in milliseconds.
    pub latency_ms: u64,
    /// Attempts currently using this proxy.
    pub inflight: u32,
    /// Remaining cooldown in seconds.
    pub cooling_secs: u64,
}

/// The rotating pool.
#[derive(Debug)]
pub struct ProxyPool {
    entries: RwLock<Vec<Arc<ProxyEntry>>>,
    limits: RwLock<PoolLimits>,
    /// Rotation cursor for the verification sweep.
    probe_cursor: AtomicUsize,
}

impl ProxyPool {
    /// Empty pool with the given limits.
    pub fn new(limits: PoolLimits) -> Self {
        Self {
            entries: RwLock::new(Vec::new()),
            limits: RwLock::new(limits),
            probe_cursor: AtomicUsize::new(0),
        }
    }

    /// Replace the limits, used on config reload.
    pub async fn set_limits(&self, limits: PoolLimits) {
        *self.limits.write().await = limits;
    }

    /// Current limits.
    pub async fn limits(&self) -> PoolLimits {
        *self.limits.read().await
    }

    /// Retained proxy count.
    pub async fn len(&self) -> usize {
        self.entries.read().await.len()
    }

    /// Whether the pool holds no proxy at all.
    pub async fn is_empty(&self) -> bool {
        self.len().await == 0
    }

    /// Number of proxies that could take a request right now.
    pub async fn available(&self) -> usize {
        let now = unix_now();
        let limits = *self.limits.read().await;
        self.entries
            .read()
            .await
            .iter()
            .filter(|entry| entry.available(now, limits))
            .count()
    }

    /// Number of proxies that passed a liveness probe.
    pub async fn verified_count(&self) -> usize {
        self.entries
            .read()
            .await
            .iter()
            .filter(|entry| entry.verified())
            .count()
    }

    /// Mark one proxy as alive after a successful probe.
    ///
    /// Returns false when the entry is no longer in the pool.
    pub async fn mark_verified(&self, key: &str, latency_ms: u64) -> bool {
        let entries = self.entries.read().await;
        let Some(entry) = entries.iter().find(|entry| entry.key() == key) else {
            return false;
        };
        entry.mark_verified(latency_ms);
        true
    }

    /// Mark one proxy as dead and park it for the cooldown.
    ///
    /// Returns false when the entry is no longer in the pool.
    pub async fn mark_unverified(&self, key: &str, cooldown_secs: u64) -> bool {
        let entries = self.entries.read().await;
        let Some(entry) = entries.iter().find(|entry| entry.key() == key) else {
            return false;
        };
        entry.mark_unverified(cooldown_secs);
        true
    }

    /// Record a failed probe for one proxy.
    ///
    /// The endpoint keeps its verified flag until it failed `max_failures`
    /// probes in a row, so one dropped route does not empty the pool.
    ///
    /// Returns false when the entry is no longer in the pool.
    pub async fn mark_probe_failed(
        &self,
        key: &str,
        cooldown_secs: u64,
        max_failures: u32,
    ) -> bool {
        let entries = self.entries.read().await;
        let Some(entry) = entries.iter().find(|entry| entry.key() == key) else {
            return false;
        };
        entry.note_probe_failure(cooldown_secs, max_failures);
        true
    }

    /// Entries to probe next, rotating through the pool.
    ///
    /// The cursor advances by `limit` on every call, so consecutive sweeps
    /// cover different windows and every endpoint is eventually probed.
    /// Entries probed less than `stale_secs` ago are skipped, so one sweep
    /// never measures the same endpoint twice.
    pub async fn candidates_for_verification(&self, limit: usize, stale_secs: u64) -> Vec<ProxySpec> {
        if limit == 0 {
            return Vec::new();
        }
        let now = unix_now();
        let entries = self.entries.read().await;
        if entries.is_empty() {
            return Vec::new();
        }
        let start = self.probe_cursor.fetch_add(limit, Ordering::Relaxed) % entries.len();
        let mut out = Vec::with_capacity(limit.min(entries.len()));
        let rotated = entries.iter().skip(start).chain(entries.iter().take(start));
        for entry in rotated {
            if entry.inflight.load(Ordering::Relaxed) > 0 {
                continue;
            }
            if entry.cooldown_until.load(Ordering::Relaxed) > now {
                continue;
            }
            let last_probe = entry.last_probe_at();
            if last_probe > 0 && now.saturating_sub(last_probe) < stale_secs {
                continue;
            }
            out.push(entry.spec.clone());
            if out.len() >= limit {
                break;
            }
        }
        out
    }

    /// Insert new proxies, deduplicated by scheme/host/port.
    ///
    /// Returns how many entries were retained.
    pub async fn merge(&self, specs: Vec<ProxySpec>) -> usize {
        if specs.is_empty() {
            return self.len().await;
        }
        let limits = *self.limits.read().await;
        let mut entries = self.entries.write().await;
        let mut seen: BTreeSet<String> = entries.iter().map(|entry| entry.key()).collect();
        for spec in specs {
            if entries.len() >= limits.max_proxies {
                break;
            }
            if seen.insert(spec.key()) {
                entries.push(Arc::new(ProxyEntry::new(spec)));
            }
        }
        entries.len()
    }

    /// Drop entries that have been failing for a long time, keeping the pool
    /// bounded when a list returns thousands of dead addresses.
    pub async fn sweep(&self) {
        let now = unix_now();
        let limits = *self.limits.read().await;
        let mut entries = self.entries.write().await;
        entries.retain(|entry| {
            if entry.inflight.load(Ordering::Relaxed) > 0 {
                return true;
            }
            let cooldown = entry.cooldown_until.load(Ordering::Relaxed);
            entry.successes.load(Ordering::Relaxed) > 0 || cooldown == 0 || cooldown > now
        });
        if entries.len() > limits.max_proxies {
            entries.truncate(limits.max_proxies);
        }
    }

    /// Choose the best available proxy and mark it in flight.
    pub async fn pick(&self) -> Option<Lease> {
        let now = unix_now();
        let limits = *self.limits.read().await;
        let entries = self.entries.read().await;
        let mut best: Option<&Arc<ProxyEntry>> = None;
        let mut best_score = u64::MAX;
        for entry in entries.iter() {
            if !entry.available(now, limits) {
                continue;
            }
            let latency = entry.latency_ms();
            // Untested endpoints are avoided until a probe proxy has been
            // burned, and each consecutive failure costs more than any
            // plausible latency difference, which is what makes rotation
            // happen without a separate health-check loop.
            let untested = if entry.successes() == 0 { 400 } else { 0 };
            let failure_penalty = u64::from(entry.failures()) * 60_000;
            let inflight = u64::from(entry.inflight());
            let score = inflight * 5_000 + latency + untested + failure_penalty;
            if score < best_score {
                best_score = score;
                best = Some(entry);
            }
        }
        let entry = Arc::clone(best?);
        entry.inflight.fetch_add(1, Ordering::Relaxed);
        Some(Lease { entry, limits })
    }

    /// Take one specific proxy by key, used by tests and admin tooling.
    pub async fn take(&self, key: &str) -> Option<Lease> {
        let limits = *self.limits.read().await;
        let entries = self.entries.read().await;
        let entry = Arc::clone(entries.iter().find(|entry| entry.key() == key)?);
        entry.inflight.fetch_add(1, Ordering::Relaxed);
        Some(Lease { entry, limits })
    }

    /// Health snapshot for the admin endpoint.
    pub async fn snapshot(&self) -> Vec<ProxyStat> {
        let now = unix_now();
        self.entries
            .read()
            .await
            .iter()
            .map(|entry| entry.snapshot(now))
            .collect()
    }

    /// Parse and merge one downloaded list.
    pub async fn ingest(&self, body: &str, source: &str) -> usize {
        let specs = parse_proxy_document(body, source);
        self.merge(specs).await
    }
}

/// RAII handle for one in-flight attempt through one proxy.
///
/// Dropping the lease always decrements the in-flight counter, so an early
/// return or a panic cannot leak concurrency slots. Outcome recording is
/// explicit: [`Lease::success`] or [`Lease::failure`].
#[derive(Debug)]
pub struct Lease {
    entry: Arc<ProxyEntry>,
    limits: PoolLimits,
}

impl Lease {
    /// Metric label for the proxy.
    pub fn key(&self) -> String {
        self.entry.key()
    }

    /// Access the underlying entry.
    pub fn entry(&self) -> &ProxyEntry {
        &self.entry
    }

    /// Record a successful attempt.
    pub fn success(&self, latency: Duration) {
        self.entry.note_success(latency);
    }

    /// Record a failed attempt that should count toward the cooldown.
    pub fn failure(&self) {
        self.entry
            .note_failure(self.limits.cooldown_secs, self.limits.max_failures);
    }

    /// Record a failure that parks the proxy immediately.
    pub fn hard_failure(&self, cooldown_secs: u64) {
        self.entry.note_hard_failure(cooldown_secs);
    }

    /// Record a transport failure: the endpoint never answered.
    ///
    /// The strike is counted, and the proxy is parked and loses its verified
    /// flag only after `max_failures` consecutive transport failures. A
    /// verified endpoint that answers one request in three stays usable, and
    /// a dead address is still parked before it can burn the ladder.
    pub fn transport_failure(&self, cooldown_secs: u64) {
        let failures = self.entry.failures.fetch_add(1, Ordering::Relaxed) + 1;
        if failures >= self.limits.max_failures.max(1) {
            self.entry.mark_unverified(cooldown_secs);
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.entry.inflight.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Parse a downloaded proxy list.
///
/// Accepted shapes: newline text, JSON arrays of strings, JSON arrays of
/// objects, and JSON envelopes (`proxies`, `data`, `results`, `list`,
/// `items`) wrapping either. Unknown lines are skipped silently.
pub fn parse_proxy_document(text: &str, source: &str) -> Vec<ProxySpec> {
    let trimmed = text.trim_start_matches('\u{feff}').trim();
    let mut out = Vec::new();
    let looks_json = trimmed.starts_with('[') || trimmed.starts_with('{');
    if looks_json {
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(trimmed) {
            collect_json(&value, source, &mut out);
        }
    }
    if out.is_empty() {
        for line in trimmed.lines() {
            let line = line.trim();
            if line.is_empty()
                || line.starts_with('#')
                || line.starts_with("//")
                || line.starts_with('<')
            {
                continue;
            }
            let token = line.split_whitespace().next().unwrap_or_default();
            if let Some(spec) = parse_proxy_token(token, source) {
                out.push(spec);
            }
        }
    }
    let mut seen = BTreeSet::new();
    out.retain(|spec| seen.insert(spec.key()));
    out
}

fn collect_json(value: &serde_json::Value, source: &str, out: &mut Vec<ProxySpec>) {
    match value {
        serde_json::Value::Array(items) => {
            for item in items {
                collect_json(item, source, out);
            }
        }
        serde_json::Value::String(text) => {
            if let Some(spec) = parse_proxy_token(text, source) {
                out.push(spec);
            }
        }
        serde_json::Value::Object(map) => {
            for key in ["proxy", "address", "url", "addr", "endpoint"] {
                if let Some(serde_json::Value::String(text)) = map.get(key) {
                    if let Some(spec) = parse_proxy_token(text, source) {
                        out.push(spec);
                    }
                }
            }
            let host = map
                .get("host")
                .or_else(|| map.get("ip"))
                .or_else(|| map.get("ip_address"))
                .and_then(serde_json::Value::as_str);
            let port = map.get("port").and_then(json_port);
            if let (Some(host), Some(port)) = (host, port) {
                let raw_scheme = map
                    .get("scheme")
                    .or_else(|| map.get("protocol"))
                    .or_else(|| map.get("type"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("http");
                // SOCKS4 is a different handshake that the HTTP client cannot
                // speak; keeping it only wastes a probe slot.
                let unsupported = matches!(
                    raw_scheme.trim().to_ascii_lowercase().as_str(),
                    "socks4" | "socks4a"
                );
                if !unsupported {
                    let scheme = ProxyScheme::parse(raw_scheme).unwrap_or(ProxyScheme::Http);
                    let token = format!("{}://{host}:{port}", scheme.as_str());
                    if let Some(spec) = parse_proxy_token(&token, source) {
                        out.push(spec);
                    }
                }
            }
            for key in ["proxies", "data", "results", "list", "items", "nodes"] {
                if let Some(nested) = map.get(key) {
                    collect_json(nested, source, out);
                }
            }
        }
        _ => {}
    }
}

fn json_port(value: &serde_json::Value) -> Option<u16> {
    match value {
        serde_json::Value::Number(number) => number.as_u64().and_then(|port| {
            if port == 0 || port > u64::from(u16::MAX) {
                None
            } else {
                Some(port as u16)
            }
        }),
        serde_json::Value::String(text) => text.trim().parse::<u16>().ok().filter(|p| *p != 0),
        _ => None,
    }
}

/// Parse one `[scheme://][user:pass@]host:port` token.
pub fn parse_proxy_token(token: &str, source: &str) -> Option<ProxySpec> {
    let token = token.trim().trim_matches(|ch| ch == '"' || ch == '\'' || ch == ',');
    if token.is_empty() || token.len() > 512 || token.contains('<') || token.contains('>') {
        return None;
    }
    let (scheme, rest) = match token.find("://") {
        Some(index) => {
            let scheme = ProxyScheme::parse(token.get(..index)?)?;
            (scheme, token.get(index + 3..)?)
        }
        None => (ProxyScheme::Http, token),
    };
    let rest = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if rest.is_empty() {
        return None;
    }
    let (credentials, host_port) = match rest.rfind('@') {
        Some(index) => (Some(rest.get(..index)?), rest.get(index + 1..)?),
        None => (None, rest),
    };
    let (host, port) = split_host_port(host_port)?;
    if !host_is_public(&host) {
        return None;
    }
    let (username, password) = match credentials {
        Some(value) => match value.find(':') {
            Some(index) => (
                Some(value.get(..index)?.to_string()),
                Some(value.get(index + 1..)?.to_string()),
            ),
            None => (Some(value.to_string()), None),
        },
        None => (None, None),
    };
    Some(ProxySpec {
        scheme,
        host,
        port,
        username,
        password,
        source: source.to_string(),
    })
}

fn split_host_port(value: &str) -> Option<(String, u16)> {
    if let Some(rest) = value.strip_prefix('[') {
        let end = rest.find(']')?;
        let host = rest.get(..end)?.to_string();
        let port = rest.get(end + 1..)?.strip_prefix(':')?;
        let port = port.parse::<u16>().ok().filter(|port| *port != 0)?;
        if host.parse::<IpAddr>().is_err() {
            return None;
        }
        return Some((host, port));
    }
    let index = value.rfind(':')?;
    let host = value.get(..index)?.trim();
    let port = value.get(index + 1..)?.trim();
    if host.is_empty() || host.contains(':') {
        return None;
    }
    let port = port.parse::<u16>().ok().filter(|port| *port != 0)?;
    if !host_is_public(host) {
        return None;
    }
    Some((host.to_ascii_lowercase(), port))
}

/// Reject loopback, RFC1918, link-local, documentation and local-only names.
pub fn host_is_public(host: &str) -> bool {
    let host = host.trim().trim_end_matches('.');
    if host.is_empty() || host.len() > 253 {
        return false;
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return is_public_ip(ip);
    }
    let lower = host.to_ascii_lowercase();
    if lower == "localhost" || lower.ends_with(".localhost") {
        return false;
    }
    for suffix in [".local", ".internal", ".lan", ".home", ".localdomain"] {
        if lower.ends_with(suffix) {
            return false;
        }
    }
    !lower.contains(' ')
}

/// Public-address predicate used for proxies and for SSRF guards.
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_v4(v4),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_public_v4(mapped);
            }
            let segments = v6.segments();
            if (segments[0] & 0xfe00) == 0xfc00 {
                return false;
            }
            if (segments[0] & 0xffc0) == 0xfe80 {
                return false;
            }
            if segments[0] == 0x2001 && segments[1] == 0x0db8 {
                return false;
            }
            !(v6.is_loopback() || v6.is_unspecified() || v6.is_multicast())
        }
    }
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    !(ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_unspecified()
        || ip.is_multicast()
        || ip.octets()[0] == 0)
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_host_port() {
        let spec = parse_proxy_token("1.2.3.4:8080", "list").expect("spec");
        assert_eq!(spec.scheme, ProxyScheme::Http);
        assert_eq!(spec.host, "1.2.3.4");
        assert_eq!(spec.port, 8080);
    }

    #[test]
    fn parses_scheme_and_credentials() {
        let spec = parse_proxy_token("socks5://user:pass@5.6.7.8:1080", "list").expect("spec");
        assert_eq!(spec.scheme, ProxyScheme::Socks5);
        assert_eq!(spec.username.as_deref(), Some("user"));
        assert_eq!(spec.password.as_deref(), Some("pass"));
        assert_eq!(spec.port, 1080);
    }

    #[test]
    fn parses_bracketed_ipv6() {
        let spec = parse_proxy_token("[2606:4700:4700::1111]:8080", "list").expect("spec");
        assert_eq!(spec.host, "2606:4700:4700::1111");
        assert_eq!(spec.port, 8080);
    }

    #[test]
    fn rejects_private_and_loopback() {
        for token in [
            "127.0.0.1:8080",
            "10.1.2.3:3128",
            "192.168.1.1:8080",
            "172.16.0.1:8080",
            "localhost:8080",
            "router.local:80",
            "[::1]:8080",
        ] {
            assert!(parse_proxy_token(token, "list").is_none(), "{token}");
        }
    }

    #[test]
    fn bare_hostname_is_not_a_proxy() {
        assert!(parse_proxy_token("example.com", "list").is_none());
        assert!(parse_proxy_token("not a proxy", "list").is_none());
    }

    #[test]
    fn parses_text_document_and_skips_noise() {
        let body = "# comment\n\n1.2.3.4:8080\n< html >\n5.6.7.8:3128 extra\n";
        let specs = parse_proxy_document(body, "text");
        assert_eq!(specs.len(), 2, "{specs:?}");
    }

    #[test]
    fn parses_json_array_of_strings() {
        let body = r#"["1.2.3.4:8080","socks5://5.6.7.8:1080"]"#;
        let specs = parse_proxy_document(body, "json");
        assert_eq!(specs.len(), 2);
    }

    #[test]
    fn parses_json_envelope_of_objects() {
        let body = r#"{"data":[{"proxy":"1.2.3.4:8080"},{"host":"5.6.7.8","port":3128}]}"#;
        let specs = parse_proxy_document(body, "json");
        assert_eq!(specs.len(), 2, "{specs:?}");
    }

    #[test]
    fn parses_ip_field_and_drops_socks4() {
        let body = r#"{"items":[
            {"ip":"1.2.3.4","port":8080,"protocol":"http"},
            {"ip":"5.6.7.8","port":1080,"protocol":"socks5"},
            {"ip":"9.10.11.12","port":1080,"protocol":"socks4"}
        ]}"#;
        let specs = parse_proxy_document(body, "json");
        assert_eq!(specs.len(), 2, "{specs:?}");
        assert_eq!(specs[0].scheme, ProxyScheme::Http);
        assert_eq!(specs[1].scheme, ProxyScheme::Socks5);
    }

    #[test]
    fn duplicate_entries_collapse() {
        let body = "1.2.3.4:8080\nhttp://1.2.3.4:8080\n1.2.3.4:8080\n";
        assert_eq!(parse_proxy_document(body, "text").len(), 1);
    }

    #[tokio::test]
    async fn pool_merges_and_dedupes() {
        let pool = Arc::new(ProxyPool::new(PoolLimits {
            max_proxies: 10,
            per_proxy_concurrency: 2,
            cooldown_secs: 5,
            max_failures: 2,
            require_verified: false,
        }));
        let body = "1.2.3.4:8080\n1.2.3.4:8080\n5.6.7.8:3128\n";
        let retained = pool.ingest(body, "test").await;
        assert_eq!(retained, 2);
        assert_eq!(pool.available().await, 2);
    }

    #[tokio::test]
    async fn lease_records_outcomes_and_releases_slots() {
        let pool = Arc::new(ProxyPool::new(PoolLimits {
            max_proxies: 4,
            per_proxy_concurrency: 1,
            cooldown_secs: 30,
            max_failures: 1,
            require_verified: false,
        }));
        pool.ingest("1.2.3.4:8080", "test").await;
        let lease = pool.pick().await.expect("lease");
        assert_eq!(pool.available().await, 0);
        lease.failure();
        drop(lease);
        // Failure at the threshold parks the proxy.
        assert_eq!(pool.available().await, 0);
    }

    #[tokio::test]
    async fn success_clears_failures() {
        let pool = Arc::new(ProxyPool::new(PoolLimits {
            max_proxies: 4,
            per_proxy_concurrency: 1,
            cooldown_secs: 30,
            max_failures: 3,
            require_verified: false,
        }));
        pool.ingest("1.2.3.4:8080", "test").await;
        let lease = pool.pick().await.expect("lease");
        lease.failure();
        lease.success(Duration::from_millis(120));
        drop(lease);
        assert_eq!(pool.available().await, 1);
    }

    #[tokio::test]
    async fn unverified_proxy_is_not_leasable_until_it_is_probed() {
        let pool = Arc::new(ProxyPool::new(PoolLimits {
            max_proxies: 4,
            per_proxy_concurrency: 1,
            cooldown_secs: 30,
            max_failures: 3,
            require_verified: true,
        }));
        pool.ingest("1.2.3.4:8080", "test").await;
        assert_eq!(pool.available().await, 0, "list membership is not liveness");
        assert!(pool.pick().await.is_none());
        assert!(pool.mark_verified("http://1.2.3.4:8080", 42).await);
        assert_eq!(pool.verified_count().await, 1);
        assert_eq!(pool.available().await, 1);
        assert!(pool.pick().await.is_some());
    }

    #[tokio::test]
    async fn transport_failure_parks_the_proxy_after_the_strike_limit() {
        let pool = Arc::new(ProxyPool::new(PoolLimits {
            max_proxies: 4,
            per_proxy_concurrency: 1,
            cooldown_secs: 30,
            max_failures: 3,
            require_verified: true,
        }));
        pool.ingest("1.2.3.4:8080", "test").await;
        pool.mark_verified("http://1.2.3.4:8080", 10).await;
        let lease = pool.pick().await.expect("lease");
        lease.transport_failure(30);
        drop(lease);
        assert_eq!(pool.verified_count().await, 1, "one strike must not empty the pool");
        assert_eq!(pool.available().await, 1);
        for _ in 0..2 {
            let lease = pool.pick().await.expect("lease");
            lease.transport_failure(30);
            drop(lease);
        }
        assert_eq!(pool.verified_count().await, 0);
        assert_eq!(pool.available().await, 0);
        assert!(pool.pick().await.is_none());
    }

    #[tokio::test]
    async fn a_failed_probe_keeps_a_verified_proxy_until_the_strike_limit() {
        let pool = Arc::new(ProxyPool::new(PoolLimits {
            max_proxies: 10,
            per_proxy_concurrency: 1,
            cooldown_secs: 30,
            max_failures: 3,
            require_verified: true,
        }));
        pool.ingest("1.2.3.4:8080", "test").await;
        pool.mark_verified("http://1.2.3.4:8080", 10).await;
        pool.mark_probe_failed("http://1.2.3.4:8080", 30, 3).await;
        assert_eq!(pool.verified_count().await, 1, "one failed probe is not a verdict");
        pool.mark_probe_failed("http://1.2.3.4:8080", 30, 3).await;
        assert_eq!(pool.verified_count().await, 1);
        pool.mark_probe_failed("http://1.2.3.4:8080", 30, 3).await;
        assert_eq!(pool.verified_count().await, 0);
        assert_eq!(pool.available().await, 0);
    }

    #[tokio::test]
    async fn recently_probed_entries_are_not_probed_again() {
        let pool = Arc::new(ProxyPool::new(PoolLimits {
            max_proxies: 10,
            per_proxy_concurrency: 1,
            cooldown_secs: 30,
            max_failures: 3,
            require_verified: false,
        }));
        pool.ingest("1.2.3.4:8080\n5.6.7.8:3128", "test").await;
        pool.mark_probe_failed("http://1.2.3.4:8080", 0, 3).await;
        let candidates = pool.candidates_for_verification(10, 300).await;
        assert!(
            !candidates
                .iter()
                .any(|spec| spec.key() == "http://1.2.3.4:8080"),
            "{candidates:?}"
        );
        assert_eq!(candidates.len(), 1, "{candidates:?}");
    }

    #[tokio::test]
    async fn verification_candidates_rotate_through_the_pool() {
        let pool = Arc::new(ProxyPool::new(PoolLimits {
            max_proxies: 10,
            per_proxy_concurrency: 1,
            cooldown_secs: 30,
            max_failures: 3,
            require_verified: false,
        }));
        pool.ingest("1.2.3.4:8080\n5.6.7.8:3128\n9.10.11.12:8000", "test").await;
        let first = pool.candidates_for_verification(2, 300).await;
        let second = pool.candidates_for_verification(2, 300).await;
        assert_eq!(first.len(), 2, "{first:?}");
        assert_eq!(second.len(), 2, "{second:?}");
        assert_ne!(first[0].key(), second[0].key());
    }

    #[test]
    fn url_embeds_credentials() {
        let spec = parse_proxy_token("http://user:p%40ss@1.2.3.4:8080", "list").expect("spec");
        let url = spec.to_url().expect("url");
        assert!(url.contains("1.2.3.4:8080"));
        assert!(url.contains("user"));
    }
}
