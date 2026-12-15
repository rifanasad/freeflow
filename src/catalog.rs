//! Provider model catalog with a static bootstrap fallback.
//!
//! The catalog is advisory: routing still works when a listing endpoint is
//! down, because the configured bootstrap models are kept. A listing only
//! replaces the models it successfully fetched, and free-only listings are
//! curated down to the models the upstream prices at zero.
//!
//! Providers are ordered by routing priority — the OpenCode free tier leads —
//! so the `auto` chain tries the primary free tier first.

mod fetch;

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

use crate::config::{Config, ProviderConfig};
use crate::error::{Error, Result};
use crate::model::{unix_now, Candidate, ModelInfo, AUTO_MODEL};

/// Live model table.
#[derive(Debug)]
pub struct Catalog {
    models: RwLock<Vec<ModelInfo>>,
    updated: AtomicU64,
}

impl Catalog {
    /// Empty catalog.
    pub fn new() -> Self {
        Self {
            models: RwLock::new(Vec::new()),
            updated: AtomicU64::new(0),
        }
    }

    /// Catalog seeded from the configured bootstrap models.
    pub fn bootstrap(config: &Config) -> Self {
        let catalog = Self::new();
        catalog.install(bootstrap_models(config));
        catalog
    }

    /// Replace the table.
    pub fn install(&self, models: Vec<ModelInfo>) {
        if let Ok(mut guard) = self.models.write() {
            *guard = models;
        }
        self.updated.store(unix_now(), Ordering::Relaxed);
    }

    /// Copy of the current table.
    pub fn snapshot(&self) -> Vec<ModelInfo> {
        self.models
            .read()
            .map(|guard| guard.clone())
            .unwrap_or_default()
    }

    /// Number of known models.
    pub fn len(&self) -> usize {
        self.models
            .read()
            .map(|guard| guard.len())
            .unwrap_or_default()
    }

    /// Whether the catalog is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Last successful install, as a Unix timestamp.
    pub fn updated_at(&self) -> u64 {
        self.updated.load(Ordering::Relaxed)
    }

    /// Expand a requested model id into an ordered candidate list.
    ///
    /// Explicit ids resolve first. When `allow_fallback` is on, the configured
    /// chain and then the whole catalog follow, so a rate-limited model never
    /// fails the client request.
    pub fn resolve(&self, requested: &str, config: &Config) -> Result<Vec<Candidate>> {
        let limit = config.routing.max_candidates.max(1);
        let mut out: Vec<Candidate> = Vec::new();
        let mut seen: HashSet<(String, String)> = HashSet::new();

        if requested != AUTO_MODEL {
            if let Some(candidate) = self.lookup(requested, config) {
                seen.insert((candidate.provider.clone(), candidate.model.clone()));
                out.push(candidate);
            } else if !config.routing.allow_fallback {
                return Err(Error::UnknownModel(requested.to_string()));
            }
        }

        if requested == AUTO_MODEL || config.routing.allow_fallback {
            for id in &config.routing.auto_chain {
                if let Some(candidate) = self.lookup(id, config) {
                    let key = (candidate.provider.clone(), candidate.model.clone());
                    if seen.insert(key) {
                        out.push(candidate);
                    }
                }
                if out.len() >= limit {
                    break;
                }
            }
            if out.len() < limit {
                for candidate in self.all_candidates(config) {
                    let key = (candidate.provider.clone(), candidate.model.clone());
                    if seen.insert(key) {
                        out.push(candidate);
                    }
                    if out.len() >= limit {
                        break;
                    }
                }
            }
        }

        if out.is_empty() {
            return Err(Error::UnknownModel(requested.to_string()));
        }
        out.truncate(limit);
        Ok(out)
    }

    /// Resolve one id, accepting `prefix/model`, `provider/model` or a bare
    /// catalog id.
    fn lookup(&self, id: &str, config: &Config) -> Option<Candidate> {
        if let Some((head, tail)) = id.split_once('/') {
            if tail.is_empty() {
                return None;
            }
            for (name, provider) in config.enabled_providers() {
                if name == head || provider.prefix == head {
                    return Some(Candidate {
                        provider: name.clone(),
                        prefix: provider.prefix.clone(),
                        model: tail.to_string(),
                    });
                }
            }
        }
        let models = self.models.read().ok()?;
        models.iter().find(|model| model.id == id).map(|model| {
            Candidate {
                provider: model.provider.clone(),
                prefix: model.prefix.clone(),
                model: model.upstream.clone(),
            }
        })
    }

    fn all_candidates(&self, config: &Config) -> Vec<Candidate> {
        let models = self
            .models
            .read()
            .map(|guard| guard.clone())
            .unwrap_or_default();
        models
            .iter()
            .map(|model| Candidate {
                provider: model.provider.clone(),
                prefix: model.prefix.clone(),
                model: model.upstream.clone(),
            })
            .collect::<Vec<_>>()
            .into_iter()
            .filter(|candidate| config.providers.contains_key(&candidate.provider))
            .collect()
    }
}

impl Default for Catalog {
    fn default() -> Self {
        Self::new()
    }
}

/// Providers in routing priority: the OpenCode free tier leads, the rest
/// follow alphabetically.
fn ordered_providers(config: &Config) -> Vec<(&String, &ProviderConfig)> {
    let mut providers = config.enabled_providers();
    providers.sort_by(|a, b| {
        let (an, _) = *a;
        let (bn, _) = *b;
        provider_rank(an)
            .cmp(&provider_rank(bn))
            .then_with(|| an.cmp(bn))
    });
    providers
}

fn provider_rank(name: &str) -> u8 {
    if name == "opencode" {
        0
    } else {
        1
    }
}

fn bootstrap_models(config: &Config) -> Vec<ModelInfo> {
    let mut out = Vec::new();
    for (name, provider) in ordered_providers(config) {
        for model in &provider.models {
            out.push(ModelInfo::new(name, &provider.prefix, model));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_model_resolves_with_prefix() {
        let config = Config::default();
        let catalog = Catalog::bootstrap(&config);
        let chain = catalog.resolve("oc/deepseek-v4.1-flash-free", &config).expect("chain");
        assert_eq!(chain[0].provider, "opencode");
        assert_eq!(chain[0].model, "deepseek-v4.1-flash-free");
    }

    #[test]
    fn auto_expands_to_many_candidates() {
        let config = Config::default();
        let catalog = Catalog::bootstrap(&config);
        let chain = catalog.resolve(AUTO_MODEL, &config).expect("chain");
        assert!(chain.len() > 1, "{chain:?}");
        assert_eq!(chain[0].provider, "opencode");
    }

    #[test]
    fn unknown_model_falls_back() {
        let config = Config::default();
        let catalog = Catalog::bootstrap(&config);
        let chain = catalog.resolve("nope/missing", &config).expect("chain");
        assert!(!chain.is_empty());
        assert_eq!(chain[0].provider, "opencode");
    }

    #[test]
    fn unknown_model_fails_without_fallback() {
        let mut config = Config::default();
        config.routing.allow_fallback = false;
        let catalog = Catalog::bootstrap(&config);
        assert!(catalog.resolve("nope/missing", &config).is_err());
    }

    #[test]
    fn provider_name_prefix_also_works() {
        let config = Config::default();
        let catalog = Catalog::bootstrap(&config);
        let chain = catalog
            .resolve("opencode/deepseek-v4.1-flash-free", &config)
            .expect("chain");
        assert_eq!(chain[0].prefix, "oc");
    }
}