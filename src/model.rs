//! Wire types shared by the API, catalog and dispatcher.

use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde_json::value::Value;

use crate::error::{Error, Result};

/// Model id that expands to the routing chain.
pub const AUTO_MODEL: &str = "auto";

/// One model exposed by the gateway.
#[derive(Debug, Clone, Serialize)]
pub struct ModelInfo {
    /// Id the client sends, for example `oc/deepseek-v4.1-flash-free`.
    pub id: String,
    /// OpenAI object discriminator.
    pub object: &'static str,
    /// Unix timestamp; zero because the catalog is live.
    pub created: u64,
    /// Provider family the model belongs to.
    pub owned_by: String,
    /// Canonical provider name.
    pub provider: String,
    /// Client-visible prefix, for example `oc`.
    pub prefix: String,
    /// Model id as the upstream expects it.
    pub upstream: String,
    /// Always true: the gateway only advertises free models.
    pub free: bool,
}

impl ModelInfo {
    /// Build an entry for one upstream model.
    pub fn new(provider: &str, prefix: &str, upstream: &str) -> Self {
        Self {
            id: format!("{prefix}/{upstream}"),
            object: "model",
            created: 0,
            owned_by: provider.to_string(),
            provider: provider.to_string(),
            prefix: prefix.to_string(),
            upstream: upstream.to_string(),
            free: true,
        }
    }

    /// The synthetic `auto` entry.
    pub fn auto(candidates: usize) -> Self {
        Self {
            id: AUTO_MODEL.to_string(),
            object: "model",
            created: 0,
            owned_by: "freeflow".to_string(),
            provider: "freeflow".to_string(),
            prefix: "freeflow".to_string(),
            upstream: format!("{candidates} candidates"),
            free: true,
        }
    }
}

/// A concrete (provider, model) pair ready to be called.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    /// Canonical provider name.
    pub provider: String,
    /// Client-visible prefix.
    pub prefix: String,
    /// Upstream model id.
    pub model: String,
}

impl Candidate {
    /// Client-visible model id.
    pub fn label(&self) -> String {
        format!("{}/{}", self.prefix, self.model)
    }
}

impl Hash for Candidate {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.provider.hash(state);
        self.prefix.hash(state);
        self.model.hash(state);
    }
}

/// A validated chat completion request.
#[derive(Debug, Clone)]
pub struct ChatRequest {
    /// Requested model, `auto` when the client omitted it.
    pub model: String,
    /// Whether the client expects server-sent events.
    pub stream: bool,
    /// Original body, forwarded upstream with only `model` rewritten.
    pub body: Value,
    /// Cache identity, present only for deterministic non-streaming calls.
    pub cache_key: Option<u64>,
}

impl ChatRequest {
    /// Validate the incoming body and extract routing fields.
    pub fn parse(body: Value) -> Result<Self> {
        let object = body
            .as_object()
            .ok_or_else(|| Error::BadRequest("body must be a JSON object".to_string()))?;

        let model = match object.get("model") {
            None | Some(Value::Null) => AUTO_MODEL.to_string(),
            Some(Value::String(value)) if value.trim().is_empty() => AUTO_MODEL.to_string(),
            Some(Value::String(value)) => value.trim().to_string(),
            Some(_) => return Err(Error::BadRequest("model must be a string".to_string())),
        };

        let stream = match object.get("stream") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(value)) => *value,
            Some(_) => return Err(Error::BadRequest("stream must be a boolean".to_string())),
        };

        match object.get("messages") {
            Some(Value::Array(messages)) if !messages.is_empty() => {
                for message in messages {
                    let entry = message.as_object().ok_or_else(|| {
                        Error::BadRequest("each message must be an object".to_string())
                    })?;
                    match entry.get("role") {
                        Some(Value::String(_)) => {}
                        _ => {
                            return Err(Error::BadRequest(
                                "each message needs a string role".to_string(),
                            ))
                        }
                    }
                    let has_content = entry
                        .get("content")
                        .map(|content| !content.is_null())
                        .unwrap_or(false);
                    if !has_content && entry.get("tool_calls").is_none() {
                        return Err(Error::BadRequest(
                            "each message needs content or tool_calls".to_string(),
                        ));
                    }
                }
            }
            Some(Value::Array(_)) => {
                return Err(Error::BadRequest("messages must not be empty".to_string()))
            }
            _ => return Err(Error::BadRequest("messages must be an array".to_string())),
        }

        if let Some(Value::Number(number)) = object.get("n") {
            if number.as_u64().unwrap_or(1) > 1 {
                return Err(Error::BadRequest(
                    "n > 1 is not supported by free tiers".to_string(),
                ));
            }
        }

        let cache_key = if stream { None } else { Some(hash_body(&body)) };
        Ok(Self {
            model,
            stream,
            body,
            cache_key,
        })
    }

    /// Body to forward, with `model` replaced by the candidate's upstream id.
    pub fn upstream_body(&self, candidate: &Candidate) -> Value {
        let mut body = self.body.clone();
        if let Some(object) = body.as_object_mut() {
            object.insert(
                "model".to_string(),
                Value::String(candidate.model.clone()),
            );
            object.insert(
                "stream".to_string(),
                Value::Bool(self.stream),
            );
        }
        body
    }

    /// Rough size of the prompt, used to order candidates on tight budgets.
    pub fn prompt_chars(&self) -> usize {
        self.body
            .get("messages")
            .and_then(Value::as_array)
            .map(|messages| {
                messages
                    .iter()
                    .map(|message| message.to_string().len())
                    .sum::<usize>()
            })
            .unwrap_or(0)
    }
}

/// Stable hash of everything that affects the Upstream answer.
fn hash_body(body: &Value) -> u64 {
    let mut normalized = body.clone();
    if let Some(object) = normalized.as_object_mut() {
        object.remove("stream");
        object.remove("stream_options");
        object.remove("user");
    }
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    normalized.to_string().hash(&mut hasher);
    hasher.finish()
}

/// Seconds since the Unix epoch.
pub fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0)
}

/// Rewrite the `model` field of a JSON completion body, if present.
pub fn rewrite_model(body: &mut Value, model: &str) {
    if let Some(object) = body.as_object_mut() {
        object.insert("model".to_string(), Value::String(model.to_string()));
    }
}

/// Sorted map type used by provider headers.
pub type Headers = BTreeMap<String, String>;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample() -> Value {
        json!({
            "model": "auto",
            "messages": [{"role": "user", "content": "hi"}],
        })
    }

    #[test]
    fn missing_model_becomes_auto() {
        let request = ChatRequest::parse(json!({
            "messages": [{"role": "user", "content": "hi"}],
        }))
        .expect("parse");
        assert_eq!(request.model, AUTO_MODEL);
        assert!(!request.stream);
        assert!(request.cache_key.is_some());
    }

    #[test]
    fn streaming_is_not_cached() {
        let mut body = sample();
        body["stream"] = json!(true);
        let request = ChatRequest::parse(body).expect("parse");
        assert!(request.stream);
        assert!(request.cache_key.is_none());
    }

    #[test]
    fn empty_messages_rejected() {
        let err = ChatRequest::parse(json!({"model": "auto", "messages": []})).unwrap_err();
        assert!(matches!(err, Error::BadRequest(_)));
    }

    #[test]
    fn message_without_content_rejected() {
        let err = ChatRequest::parse(json!({
            "messages": [{"role": "user"}],
        }))
        .unwrap_err();
        assert!(matches!(err, Error::BadRequest(_)));
    }

    #[test]
    fn tool_calls_are_enough() {
        let request = ChatRequest::parse(json!({
            "messages": [{
                "role": "assistant",
                "content": null,
                "tool_calls": [{"id": "1", "type": "function"}],
            }],
        }))
        .expect("parse");
        assert_eq!(request.model, AUTO_MODEL);
    }

    #[test]
    fn upstream_body_rewrites_model() {
        let request = ChatRequest::parse(sample()).expect("parse");
        let candidate = Candidate {
            provider: "opencode".to_string(),
            prefix: "oc".to_string(),
            model: "deepseek-v4.1-flash-free".to_string(),
        };
        let body = request.upstream_body(&candidate);
        assert_eq!(body["model"], json!("deepseek-v4.1-flash-free"));
        assert_eq!(request.body["model"], json!("auto"));
    }

    #[test]
    fn hash_ignores_stream_flag() {
        let a = ChatRequest::parse(sample()).expect("parse");
        let mut body = sample();
        body["stream"] = json!(false);
        let b = ChatRequest::parse(body).expect("parse");
        assert_eq!(a.cache_key, b.cache_key);
    }

    #[test]
    fn model_entry_is_prefixed() {
        let entry = ModelInfo::new("opencode", "oc", "big-pickle");
        assert_eq!(entry.id, "oc/big-pickle");
        assert_eq!(entry.owned_by, "opencode");
    }
}
