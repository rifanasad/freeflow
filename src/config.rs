//! Layered configuration: defaults, then TOML, then `FREEFLOW_*` environment.

mod env;
mod providers;
mod sections;

pub use providers::ProviderConfig;
pub use sections::{CacheConfig, EgressConfig, RoutingConfig, ServerConfig};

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
        // OpenCode-only by default: the Zen free tier is the lane under test,
        // and its unlimited access comes from per-attempt identity rotation,
        // egress rotation and fall-through across the free models. Kilo and
        // Pollinations stay implemented (and unit-tested) but are not wired in;
        // re-adding one is a single `providers.insert` line.
        let mut providers = BTreeMap::new();
        providers.insert("opencode".to_string(), ProviderConfig::opencode());
        Self {
            server: ServerConfig::default(),
            routing: RoutingConfig::default(),
            egress: EgressConfig::default(),
            cache: CacheConfig::default(),
            providers,
        }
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
        self.server
            .bind
            .parse::<SocketAddr>()
            .map_err(|err| Error::Config(format!("invalid server.bind {:?}: {err}", self.server.bind)))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid_and_loopback() {
        let config = Config::default();
        config.validate().expect("default config");
        assert_eq!(config.server.bind, "127.0.0.1:8790");
        assert!(config.egress.direct);
        assert_eq!(config.enabled_providers().len(), 1);
        assert!(config.providers.contains_key("opencode"));
    }

    #[test]
    fn toml_round_trip_keeps_providers() {
        let config = Config::default();
        let text = config.to_toml().expect("serialize");
        let parsed: Config = toml::from_str(&text).expect("parse");
        assert_eq!(parsed.providers.len(), config.providers.len());
        assert_eq!(parsed.routing.rpm_per_egress, config.routing.rpm_per_egress);
        assert!(parsed.providers["opencode"].free_only);
    }

    #[test]
    fn invalid_bind_is_rejected() {
        let mut config = Config::default();
        config.server.bind = "not-an-address".to_string();
        assert!(config.validate().is_err());
    }

    #[test]
    fn zero_attempts_is_rejected() {
        let mut config = Config::default();
        config.routing.attempts_per_model = 0;
        assert!(config.validate().is_err());
    }
}