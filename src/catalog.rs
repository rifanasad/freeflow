//! Provider model catalog with a static bootstrap fallback.
//!
//! The catalog is advisory: routing still works when a listing endpoint is
//! down, because the configured bootstrap models are kept. A listing only
//! replaces the models it successfully fetched.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;
use std::time::Duration;

use serde_json::Value;

use crate::config::Config;
use crate::error::{Error, Result};
use crate::model::{unix_now, Candidate, ModelInfo, AUTO_MODEL};

/// Attempts per model listing before the bootstrap table is kept.
const LISTING_ATTEMPTS: usize = 3;
/// Base delay between listing attempts, milliseconds.
const LISTING_BACKOFF_MS: u64 = 250;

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

    /// Fetch every provider listing in parallel and install the merged table.
    pub async fn refresh(&self, config: &Config, client: &reqwest::Client) -> usize {
        let providers = config.enabled_providers();
        let mut work = Vec::new();
        for entry in providers.iter() {
            let (name, provider) = *entry;
            if let Some(url) = provider.models_url.clone() {
                let name = name.clone();
                work.push(async move { (name, fetch_models(client, &url).await) });
            }
        }
        let results = futures_util::future::join_all(work).await;

        let mut per_provider: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for entry in providers.iter() {
            let (name, provider) = *entry;
            per_provider.insert(name.clone(), provider.models.clone());
        }
        for (name, result) in results {
            if let Ok(models) = result {
                if !models.is_empty() {
                    per_provider.insert(name, models);
                }
            }
        }

        let mut merged = Vec::new();
        for (name, models) in per_provider {
            let Some(provider) = config.providers.get(&name) else {
                continue;
            };
            let mut seen = HashSet::new();
            for model in models {
                if model.is_empty() || !seen.insert(model.clone()) {
                    continue;
                }
                merged.push(ModelInfo::new(&name, &provider.prefix, &model));
            }
        }
        let total = merged.len();
        self.install(merged);
        total
    }
}

impl Default for Catalog {
    fn default() -> Self {
        Self::new()
    }
}

fn bootstrap_models(config: &Config) -> Vec<ModelInfo> {
    let mut out = Vec::new();
    for entry in config.enabled_providers().iter() {
        let (name, provider) = *entry;
        for model in &provider.models {
            out.push(ModelInfo::new(name, &provider.prefix, model));
        }
    }
    out
}

async fn fetch_models(client: &reqwest::Client, url: &str) -> Result<Vec<String>> {
    // A mobile network drops routes for seconds at a time; one failed listing
    // would leave the gateway with a nine-model bootstrap catalog instead of
    // the real table.
    let mut last_error: Option<Error> = None;
    for attempt in 0..LISTING_ATTEMPTS {
        match fetch_models_once(client, url).await {
            Ok(models) if !models.is_empty() => return Ok(models),
            Ok(_) => {
                last_error = Some(Error::Upstream {
                    status: 502,
                    message: format!("model listing {url} returned no models"),
                });
            }
            Err(err) => last_error = Some(err),
        }
        if attempt + 1 < LISTING_ATTEMPTS {
            let delay = Duration::from_millis(LISTING_BACKOFF_MS * (1 << attempt));
            tokio::time::sleep(delay).await;
        }
    }
    Err(last_error.unwrap_or_else(|| Error::Upstream {
        status: 502,
        message: format!("model listing {url} failed"),
    }))
}

async fn fetch_models_once(client: &reqwest::Client, url: &str) -> Result<Vec<String>> {
    let response = client
        .get(url)
        .timeout(Duration::from_secs(20))
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::USER_AGENT, crate::identity::USER_AGENT)
        .send()
        .await?;
    let status = response.status();
    if !status.is_success() {
        return Err(Error::Upstream {
            status: status.as_u16(),
            message: format!("model listing {url}"),
        });
    }
    let bytes = response.bytes().await?;
    if bytes.len() > 8 * 1024 * 1024 {
        return Err(Error::Upstream {
            status: 502,
            message: format!("model listing {url} is too large"),
        });
    }
    let value: Value = serde_json::from_slice(&bytes)?;
    let mut ids = Vec::new();
    collect_model_ids(&value, &mut ids);
    let mut seen = HashSet::new();
    ids.retain(|id| !id.is_empty() && seen.insert(id.clone()));
    Ok(ids)
}

fn collect_model_ids(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::Array(items) => {
            for item in items {
                collect_model_ids(item, out);
            }
        }
        Value::String(text) => out.push(text.trim().to_string()),
        Value::Object(map) => {
            if let Some(Value::String(id)) = map.get("id") {
                out.push(id.trim().to_string());
            } else if let Some(Value::String(name)) = map.get("name") {
                out.push(name.trim().to_string());
            }
            for key in ["data", "models", "items", "result"] {
                if let Some(nested) = map.get(key) {
                    collect_model_ids(nested, out);
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_openai_listing() {
        let value = json!({"data": [{"id": "alpha"}, {"id": "beta"}]});
        let mut ids = Vec::new();
        collect_model_ids(&value, &mut ids);
        assert_eq!(ids, vec!["alpha", "beta"]);
    }

    #[test]
    fn parses_plain_array_and_objects() {
        let value = json!(["a", {"name": "b"}]);
        let mut ids = Vec::new();
        collect_model_ids(&value, &mut ids);
        assert_eq!(ids, vec!["a", "b"]);
    }

    #[test]
    fn explicit_model_resolves_with_prefix() {
        let config = Config::default();
        let catalog = Catalog::bootstrap(&config);
        let chain = catalog.resolve("oc/big-pickle", &config).expect("chain");
        assert_eq!(chain[0].provider, "opencode");
        assert_eq!(chain[0].model, "big-pickle");
    }

    #[test]
    fn auto_expands_to_many_candidates() {
        let config = Config::default();
        let catalog = Catalog::bootstrap(&config);
        let chain = catalog.resolve(AUTO_MODEL, &config).expect("chain");
        assert!(chain.len() > 1, "{chain:?}");
        assert_eq!(chain[0].provider, "kilo");
    }

    #[test]
    fn unknown_model_falls_back() {
        let config = Config::default();
        let catalog = Catalog::bootstrap(&config);
        let chain = catalog.resolve("nope/missing", &config).expect("chain");
        assert!(!chain.is_empty());
        assert_eq!(chain[0].provider, "kilo");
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
