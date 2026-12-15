//! Listing fetch: pull every provider's model listing, curate free-only
//! listings, and install the merged table in routing priority order.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use serde_json::Value;

use super::ordered_providers;
use super::Catalog;
use crate::config::Config;
use crate::error::{Error, Result};
use crate::model::ModelInfo;

/// Attempts per model listing before the bootstrap table is kept.
const LISTING_ATTEMPTS: usize = 3;
/// Base delay between listing attempts, milliseconds.
const LISTING_BACKOFF_MS: u64 = 250;
/// Hard cap on one downloaded listing.
const MAX_LISTING_BYTES: usize = 8 * 1024 * 1024;

impl Catalog {
    /// Fetch every provider listing in parallel and install the merged table.
    ///
    /// Providers are installed in routing priority order, OpenCode first, so
    /// the `auto` chain tries the primary free tier before the others. A
    /// provider whose listing fails keeps its bootstrap models.
    pub async fn refresh(&self, config: &Config, client: &reqwest::Client) -> usize {
        let providers = ordered_providers(config);
        let mut work = Vec::new();
        for (name, provider) in providers.iter() {
            if let Some(url) = provider.models_url.clone() {
                let name = (*name).clone();
                let free_only = provider.free_only;
                work.push(async move { (name, fetch_models(client, &url, free_only).await) });
            }
        }
        let results = futures_util::future::join_all(work).await;

        let mut fetched: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (name, result) in results {
            if let Ok(models) = result {
                if !models.is_empty() {
                    fetched.insert(name, models);
                }
            }
        }

        let mut merged = Vec::new();
        for (name, provider) in providers.iter() {
            let name = *name;
            let models = match fetched.get(name) {
                Some(models) => models.clone(),
                None => provider.models.clone(),
            };
            let mut seen = HashSet::new();
            for model in models {
                if model.is_empty() || !seen.insert(model.clone()) {
                    continue;
                }
                merged.push(ModelInfo::new(name, &provider.prefix, &model));
            }
        }
        let total = merged.len();
        self.install(merged);
        total
    }
}

async fn fetch_models(client: &reqwest::Client, url: &str, free_only: bool) -> Result<Vec<String>> {
    // A mobile network drops routes for seconds at a time; one failed listing
    // would leave the gateway with the bootstrap table instead of the live one.
    let mut last_error: Option<Error> = None;
    for attempt in 0..LISTING_ATTEMPTS {
        match fetch_models_once(client, url, free_only).await {
            Ok(models) if !models.is_empty() => {
                return Ok(if free_only { free_first(models) } else { models });
            }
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

async fn fetch_models_once(
    client: &reqwest::Client,
    url: &str,
    free_only: bool,
) -> Result<Vec<String>> {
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
    if bytes.len() > MAX_LISTING_BYTES {
        return Err(Error::Upstream {
            status: 502,
            message: format!("model listing {url} is too large"),
        });
    }
    let value: Value = serde_json::from_slice(&bytes)?;
    let mut ids = Vec::new();
    collect_model_ids(&value, free_only, &mut ids);
    let mut seen = HashSet::new();
    ids.retain(|id| !id.is_empty() && seen.insert(id.clone()));
    Ok(ids)
}

fn collect_model_ids(value: &Value, free_only: bool, out: &mut Vec<String>) {
    match value {
        Value::Array(items) => {
            for item in items {
                collect_model_ids(item, free_only, out);
            }
        }
        Value::String(text) => out.push(text.trim().to_string()),
        Value::Object(map) => {
            if let Some(Value::String(id)) = map.get("id") {
                if !free_only || cost_is_free(map.get("cost")) {
                    out.push(id.trim().to_string());
                }
            } else if let Some(Value::String(name)) = map.get("name") {
                if !free_only || cost_is_free(map.get("cost")) {
                    out.push(name.trim().to_string());
                }
            }
            for key in ["data", "models", "items", "result"] {
                if let Some(nested) = map.get(key) {
                    collect_model_ids(nested, free_only, out);
                }
            }
        }
        _ => {}
    }
}

/// True when a model's `cost` object declares at least one price and every
/// price in it is zero.
fn cost_is_free(cost: Option<&Value>) -> bool {
    let Some(cost) = cost else {
        return false;
    };
    let mut prices = Vec::new();
    collect_prices(cost, &mut prices);
    !prices.is_empty() && prices.iter().all(|price| *price == 0.0)
}

/// Collect every declared price inside a cost object. Tier multipliers are
/// factors rather than prices and are skipped.
fn collect_prices(value: &Value, out: &mut Vec<f64>) {
    match value {
        Value::Object(map) => {
            for (key, entry) in map {
                if key == "multipliers" {
                    continue;
                }
                if matches!(key.as_str(), "price" | "read" | "write") {
                    if let Some(number) = entry.as_f64() {
                        out.push(number);
                    }
                } else {
                    collect_prices(entry, out);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_prices(item, out);
            }
        }
        _ => {}
    }
}

/// Order a curated listing so the models the free tier names explicitly lead.
fn free_first(models: Vec<String>) -> Vec<String> {
    let (named, rest): (Vec<String>, Vec<String>) = models
        .into_iter()
        .partition(|model| model.ends_with("-free"));
    named.into_iter().chain(rest).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_openai_listing() {
        let value = json!({"data": [{"id": "alpha"}, {"id": "beta"}]});
        let mut ids = Vec::new();
        collect_model_ids(&value, false, &mut ids);
        assert_eq!(ids, vec!["alpha", "beta"]);
    }

    #[test]
    fn parses_plain_array_and_objects() {
        let value = json!(["a", {"name": "b"}]);
        let mut ids = Vec::new();
        collect_model_ids(&value, false, &mut ids);
        assert_eq!(ids, vec!["a", "b"]);
    }

    #[test]
    fn free_only_keeps_zero_cost_models() {
        let value = json!({"data": [
            {"id": "free-one", "cost": {"text": {
                "input": {"price": 0, "cache": {"read": 0}},
                "output": {"price": 0}}}},
            {"id": "paid-one", "cost": {"text": {
                "input": {"price": 1.75}, "output": {"price": 14}}}},
            {"id": "no-cost"}
        ]});
        let mut ids = Vec::new();
        collect_model_ids(&value, true, &mut ids);
        assert_eq!(ids, vec!["free-one"]);
    }

    #[test]
    fn multipliers_are_not_prices() {
        let value = json!({"data": [
            {"id": "batch-free", "cost": {
                "multipliers": [{"factor": {"text": 0.5}}],
                "text": {"input": {"price": 0}, "output": {"price": 0}}}}
        ]});
        let mut ids = Vec::new();
        collect_model_ids(&value, true, &mut ids);
        assert_eq!(ids, vec!["batch-free"]);
    }

    #[test]
    fn free_first_puts_the_named_free_tier_ahead() {
        let models = vec![
            "big-pickle".to_string(),
            "z-free".to_string(),
            "a-free".to_string(),
        ];
        assert_eq!(
            free_first(models),
            vec![
                "z-free".to_string(),
                "a-free".to_string(),
                "big-pickle".to_string()
            ]
        );
    }
}