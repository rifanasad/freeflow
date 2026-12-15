//! The upstream provider definitions.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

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
    /// Keep only models the listing marks as free (every declared price zero).
    ///
    /// A free-tier gateway must not advertise models the anonymous lane will
    /// reject, so listings that mix paid and free tiers are curated down.
    pub free_only: bool,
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
            free_only: false,
            headers: BTreeMap::new(),
            models: Vec::new(),
        }
    }
}

impl ProviderConfig {
    /// OpenCode Zen free tier.
    ///
    /// The bootstrap list is the free set the Zen listing advertises with a
    /// zero price; the live listing is curated by the same rule when it can be
    /// fetched, so a dead listing endpoint degrades to the same models.
    pub fn opencode() -> Self {
        Self {
            prefix: "oc".to_string(),
            base_url: "https://opencode.ai/inference/openai/v1".to_string(),
            chat_path: "/chat/completions".to_string(),
            models_url: Some("https://opencode.ai/zen/v1/models".to_string()),
            api_key: Some("public".to_string()),
            identity: true,
            enabled: true,
            free_only: true,
            headers: BTreeMap::new(),
            models: vec![
                "mimo-v2.6-flash-free".to_string(),
                "deepseek-v4.1-flash-free".to_string(),
                "iceman-free".to_string(),
                "nemotron-3.5-super-vl-free".to_string(),
                "jev-1.13-free".to_string(),
                "nemotron-3.5-lightning-free".to_string(),
                "hy4-flash-free".to_string(),
                "subq-savant-1.4-free".to_string(),
                "muse-ember-1.1-free".to_string(),
                "flint-v1.1-free".to_string(),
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
            free_only: false,
            headers: BTreeMap::new(),
            models: vec![
                "kilo-auto/free".to_string(),
                "kilo-auto/efficient".to_string(),
            ],
        }
    }

    /// Pollinations anonymous lane: the last-resort free fallback.
    ///
    /// No auth and no listing endpoint: the anonymous Classic API is keyed by
    /// IP, so the egress pool supplies the rotation, and its `/openai/models`
    /// listing advertises an `openai-fast` alias that currently resolves to a
    /// backend the endpoint rejects. The bootstrap names the models the
    /// anonymous tier actually serves; `400 invalid model` is switchable, so a
    /// dead id falls through instead of failing the request.
    pub fn pollinations() -> Self {
        Self {
            prefix: "poll".to_string(),
            base_url: "https://text.pollinations.ai".to_string(),
            chat_path: "/openai".to_string(),
            models_url: None,
            api_key: None,
            identity: false,
            enabled: true,
            free_only: false,
            headers: BTreeMap::new(),
            models: vec!["openai-large".to_string(), "mistral".to_string()],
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chat_url_joins_without_double_slash() {
        let provider = ProviderConfig::opencode();
        assert_eq!(
            provider.chat_url(),
            "https://opencode.ai/inference/openai/v1/chat/completions"
        );
    }

    #[test]
    fn opencode_bootstraps_the_free_tier() {
        let provider = ProviderConfig::opencode();
        assert!(provider.free_only);
        for model in [
            "mimo-v2.6-flash-free",
            "deepseek-v4.1-flash-free",
            "nemotron-3.5-lightning-free",
        ] {
            assert!(
                provider.models.iter().any(|entry| entry == model),
                "{model} missing from the bootstrap list"
            );
        }
    }

    #[test]
    fn kilo_keeps_its_full_listing() {
        let provider = ProviderConfig::kilo();
        assert!(!provider.free_only);
    }
}