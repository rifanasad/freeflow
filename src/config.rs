//! Layered configuration: defaults, then TOML, then `FREEFLOW_*` environment.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// Top-level configuration document.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct Config {
    /// Listener and request limits.
    pub server: ServerConfig,
    /// Candidate resolution and attempt ladder.
    pub routing: RoutingConfig,
    /// Egress proxy pool.
    pub egress: EgressConfig,
    /// Response cache and request coalescing.
    pub cache: CacheConfig,
    /// Upstream providers, keyed by canonical name.
    pub providers: BTreeMap<String, ProviderConfig>,
}

impl Default for Config {
    fn default() -> Self {
        let mut providers = BTreeMap::new();
        providers.insert("opencode".to_string(), ProviderConfig::opencode());
        providers.insert("kilo".to_string(), ProviderConfig::kilo());
        Self {
            server: ServerConfig::default(),
            routing: RoutingConfig::default(),
            egress: EgressConfig::default(),
            cache: CacheConfig::default(),
            providers,
        }
    }
}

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
    /// Upper bound on candidates tried for one client request.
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
            max_candidates: 8,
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
                "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt".to_string(),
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

/// One upstream that speaks the OpenAI chat-completions dialect.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct ProviderConfig {
    /// Prefix exposed to clients, for example `oc` in `oc/model-name`.
    pub prefix: String,
    /// Base URL, without the chat path.
    pub base_url: String,
    /// Chat path appended to `base_url`.
    pub chat_path: String,
    /// Model listing endpoint.
    pub models_url: Option<String>,
    /// Bearer token sent upstream. Free tiers accept a literal `public`.
    pub api_key: Option<String>,
    /// Send the OpenCode CLI identity headers.
    pub identity: bool,
    /// Disable a provider without deleting its entry.
    pub enabled: bool,
    /// Extra request headers.
    pub headers: BTreeMap<String, String>,
    /// Models used when the catalog cannot be fetched.
    pub models: Vec<String>,
}

impl Default for ProviderConfig {
    fn default() -> Self {
        Self {
            prefix: "generic".to_string(),
            base_url: String::new(),
            chat_path: "/chat/completions".to_string(),
            models_url: None,
            api_key: Some("public".to_string()),
            identity: false,
            enabled: true,
            headers: BTreeMap::new(),
            models: Vec::new(),
        }
    }
}

impl ProviderConfig {
    /// OpenCode Zen free tier.
    pub fn opencode() -> Self {
        Self {
            prefix: "oc".to_string(),
            base_url: "https://opencode.ai/inference/openai/v1".to_string(),
            chat_path: "/chat/completions".to_string(),
            models_url: Some("https://opencode.ai/zen/v1/models".to_string()),
            api_key: Some("public".to_string()),
            identity: true,
            enabled: true,
            headers: BTreeMap::new(),
            models: vec![
                "deepseek-v4.1-flash-free".to_string(),
                "mimo-v2.6-flash-free".to_string(),
                "nemotron-3.5-lightning-free".to_string(),
                "hy4-flash-free".to_string(),
                "big-pickle".to_string(),
            ],
        }
    }

    /// Kilo gateway free tier.
    pub fn kilo() -> Self {
        Self {
            prefix: "kilo".to_string(),
            base_url: "https://api.kilo.ai/api/gateway".to_string(),
            chat_path: "/chat/completions".to_string(),
            models_url: Some("https://api.kilo.ai/api/gateway/models".to_string()),
            // The Kilo gateway accepts the free tier without an Authorization
            // header; sending one there only adds a rejection surface.
            api_key: None,
            identity: false,
            enabled: true,
            headers: BTreeMap::new(),
            models: vec![
                "kilo-auto/free".to_string(),
                "kilo-auto/efficient".to_string(),
            ],
        }
    }

    /// Full URL for a chat completion.
    pub fn chat_url(&self) -> String {
        format!(
            "{}{}",
            self.base_url.trim_end_matches('/'),
            normalize_path(&self.chat_path)
        )
    }
}

fn normalize_path(path: &str) -> String {
    if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    }
}

impl Config {
    /// Load `path` when it exists, then overlay environment variables.
    pub fn load(path: &Path) -> Result<Self> {
        let mut config = if path.exists() {
            let text = std::fs::read_to_string(path)
                .map_err(|err| Error::Config(format!("read {}: {err}", path.display())))?;
            toml::from_str(&text)
                .map_err(|err| Error::Config(format!("parse {}: {err}", path.display())))?
        } else {
            Self::default()
        };
        config.apply_env();
        config.validate()?;
        Ok(config)
    }

    /// Overlay `FREEFLOW_*` variables on top of the file values.
    pub fn apply_env(&mut self) {
        if let Ok(value) = std::env::var("FREEFLOW_BIND") {
            if !value.is_empty() {
                self.server.bind = value;
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_ADMIN_TOKEN") {
            self.server.admin_token = value;
        }
        if let Ok(value) = std::env::var("FREEFLOW_DIRECT") {
            self.egress.direct = parse_bool(&value).unwrap_or(self.egress.direct);
        }
        if let Ok(value) = std::env::var("FREEFLOW_RPM") {
            if let Ok(rpm) = value.parse::<u32>() {
                if rpm > 0 {
                    self.routing.rpm_per_egress = rpm;
                }
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_TRANSPORT_RETRY_SECS") {
            if let Ok(secs) = value.parse::<u64>() {
                self.routing.transport_retry_secs = secs;
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROBE_URL") {
            self.egress.probe_url = value.trim().to_string();
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROBE_URLS") {
            let urls: Vec<String> = value
                .split(',')
                .map(str::trim)
                .filter(|url| !url.is_empty())
                .map(str::to_string)
                .collect();
            if !urls.is_empty() {
                self.egress.probe_urls = urls;
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROBE_MAX_FAILURES") {
            if let Ok(failures) = value.parse::<u32>() {
                if failures > 0 {
                    self.egress.probe_max_failures = failures;
                }
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROBE_STALE_SECS") {
            if let Ok(secs) = value.parse::<u64>() {
                if secs > 0 {
                    self.egress.probe_stale_secs = secs;
                }
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_REQUIRE_VERIFIED") {
            self.egress.require_verified = parse_bool(&value).unwrap_or(self.egress.require_verified);
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROBE_BATCH") {
            if let Ok(batch) = value.parse::<usize>() {
                if batch > 0 {
                    self.egress.probe_batch = batch;
                }
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROXY_SOURCES") {
            let sources: Vec<String> = value
                .split(',')
                .map(str::trim)
                .filter(|source| !source.is_empty())
                .map(str::to_string)
                .collect();
            if !sources.is_empty() {
                self.egress.sources = sources;
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_MODELS") {
            let models: Vec<String> = value
                .split(',')
                .map(str::trim)
                .filter(|model| !model.is_empty())
                .map(str::to_string)
                .collect();
            if !models.is_empty() {
                self.routing.auto_chain = models;
            }
        }
    }

    /// Reject configurations that cannot work.
    pub fn validate(&self) -> Result<()> {
        self.bind_addr()?;
        if self.server.request_timeout_secs == 0 {
            return Err(Error::Config("request_timeout_secs must be > 0".to_string()));
        }
        if self.server.max_body_bytes < 1024 {
            return Err(Error::Config("max_body_bytes must be >= 1024".to_string()));
        }
        if self.routing.max_candidates == 0 {
            return Err(Error::Config("max_candidates must be > 0".to_string()));
        }
        if self.routing.attempts_per_model == 0 {
            return Err(Error::Config("attempts_per_model must be > 0".to_string()));
        }
        if self.egress.per_proxy_concurrency == 0 {
            return Err(Error::Config("per_proxy_concurrency must be > 0".to_string()));
        }
        if self.egress.attempt_timeout_secs == 0 {
            return Err(Error::Config(
                "attempt_timeout_secs must be > 0".to_string(),
            ));
        }
        if !self.egress.probe_url.trim().is_empty() {
            if self.egress.probe_concurrency == 0 {
                return Err(Error::Config(
                    "probe_concurrency must be > 0".to_string(),
                ));
            }
            if self.egress.probe_batch == 0 {
                return Err(Error::Config("probe_batch must be > 0".to_string()));
            }
            if self.egress.probe_timeout_secs == 0 {
                return Err(Error::Config(
                    "probe_timeout_secs must be > 0".to_string(),
                ));
            }
        }
        if self.enabled_providers().is_empty() {
            return Err(Error::Config("no enabled provider".to_string()));
        }
        for (name, provider) in &self.providers {
            if !provider.enabled {
                continue;
            }
            if provider.base_url.trim().is_empty() {
                return Err(Error::Config(format!("provider {name} has an empty base_url")));
            }
            if provider.prefix.trim().is_empty() {
                return Err(Error::Config(format!("provider {name} has an empty prefix")));
            }
        }
        Ok(())
    }

    /// Parsed bind address.
    pub fn bind_addr(&self) -> Result<SocketAddr> {
        self.server.bind.parse::<SocketAddr>().map_err(|err| {
            Error::Config(format!("invalid server.bind {:?}: {err}", self.server.bind))
        })
    }

    /// Providers that will actually be used, in name order.
    pub fn enabled_providers(&self) -> Vec<(&String, &ProviderConfig)> {
        self.providers
            .iter()
            .filter(|(_, provider)| provider.enabled && !provider.base_url.trim().is_empty())
            .collect()
    }

    /// Serialize back to TOML, used by `--print-config`.
    pub fn to_toml(&self) -> Result<String> {
        toml::to_string_pretty(self).map_err(|err| Error::Config(err.to_string()))
    }
}

fn parse_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid_and_loopback() {
        let config = Config::default();
        config.validate().expect("default config");
        assert_eq!(config.server.bind, "127.0.0.1:8790");
        assert!(config.egress.direct);
        assert_eq!(config.enabled_providers().len(), 2);
    }

    #[test]
    fn toml_round_trip_keeps_providers() {
        let config = Config::default();
        let text = config.to_toml().expect("serialize");
        let parsed: Config = toml::from_str(&text).expect("parse");
        assert_eq!(parsed.providers.len(), config.providers.len());
        assert_eq!(parsed.routing.rpm_per_egress, config.routing.rpm_per_egress);
    }

    #[test]
    fn invalid_bind_is_rejected() {
        let mut config = Config::default();
        config.server.bind = "not-an-address".to_string();
        assert!(config.validate().is_err());
    }

    #[test]
    fn probe_targets_keep_the_legacy_url_last_and_drop_duplicates() {
        let mut config = Config::default();
        config.egress.probe_urls = vec![
            "https://a.example/head".to_string(),
            "https://a.example/head".to_string(),
        ];
        config.egress.probe_url = "https://legacy.example/head".to_string();
        let targets = config.egress.probe_targets();
        assert_eq!(
            targets,
            vec![
                "https://a.example/head".to_string(),
                "https://legacy.example/head".to_string(),
            ]
        );
    }

    #[test]
    fn zero_attempts_is_rejected() {
        let mut config = Config::default();
        config.routing.attempts_per_model = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn chat_url_joins_without_double_slash() {
        let provider = ProviderConfig::opencode();
        assert_eq!(
            provider.chat_url(),
            "https://opencode.ai/inference/openai/v1/chat/completions"
        );
    }
}
