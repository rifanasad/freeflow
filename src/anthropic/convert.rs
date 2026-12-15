//! Conversion between the Anthropic Messages wire format and OpenAI
//! chat-completions: request parsing on the way in, answer rendering on the
//! way out.

use axum::http::StatusCode;
use serde_json::{json, Map, Value};

use super::{bad, ApiError};
use crate::error::Error;
use crate::identity::Identity;
use crate::model::ChatRequest;

/// `max_tokens` default when the client omits the field.
const DEFAULT_MAX_TOKENS: u64 = 4096;

fn join_text_blocks(blocks: &[Value], context: &str) -> Result<String, Error> {
    let mut text = String::new();
    for block in blocks {
        let entry = block.as_object()
            .ok_or_else(|| bad(format!("{context} content blocks must be objects")))?;
        let kind = entry
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        if kind != "text" {
            return Err(bad(format!("unsupported {context} block type: {kind}")));
        }
        let part = entry.get("text").and_then(Value::as_str)
            .ok_or_else(|| bad(format!("{context} text block needs a string text")))?;
        text.push_str(part);
    }
    Ok(text)
}

pub(super) fn convert_request(value: &Value, model: &str) -> Result<ChatRequest, Error> {
    let object = value.as_object().ok_or_else(|| bad("body must be a JSON object"))?;
    let mut messages: Vec<Value> = Vec::new();
    match object.get("system") {
        None | Some(Value::Null) => {}
        Some(Value::String(text)) if !text.is_empty() => {
            messages.push(json!({"role": "system", "content": text}));
        }
        Some(Value::String(_)) => {}
        Some(Value::Array(blocks)) => {
            let text = join_text_blocks(blocks, "system")?;
            if !text.is_empty() { messages.push(json!({"role": "system", "content": text})); }
        }
        Some(_) => return Err(bad("system must be a string or an array of text blocks")),
    }
    let raw_messages = match object.get("messages") {
        Some(Value::Array(items)) => items,
        Some(_) => return Err(bad("messages must be an array")),
        None => return Err(bad("messages is required")),
    };
    if raw_messages.is_empty() { return Err(bad("messages must not be empty")); }
    for item in raw_messages {
        let entry = item.as_object().ok_or_else(|| bad("each message must be an object"))?;
        let role = match entry.get("role") {
            Some(Value::String(role)) => role.as_str(),
            _ => return Err(bad("each message needs a string role")),
        };
        if role != "user" && role != "assistant" {
            return Err(bad(format!("unsupported message role: {role}")));
        }
        let content = match entry.get("content") {
            Some(Value::String(text)) => text.clone(),
            Some(Value::Array(blocks)) => join_text_blocks(blocks, "message")?,
            _ => return Err(bad("message content must be a string or an array of text blocks")),
        };
        messages.push(json!({"role": role, "content": content}));
    }
    let max_tokens = match object.get("max_tokens") {
        None | Some(Value::Null) => DEFAULT_MAX_TOKENS,
        Some(Value::Number(number)) => number.as_u64()
            .ok_or_else(|| bad("max_tokens must be a positive integer"))?,
        Some(_) => return Err(bad("max_tokens must be an integer")),
    };
    let mut body = Map::new();
    body.insert("model".to_string(), Value::String(model.to_string()));
    body.insert("messages".to_string(), Value::Array(messages));
    body.insert("max_tokens".to_string(), Value::from(max_tokens));
    for name in ["temperature", "top_p"] {
        match object.get(name) {
            None | Some(Value::Null) => {}
            Some(value) if value.is_number() => { body.insert(name.to_string(), value.clone()); }
            Some(_) => return Err(bad(format!("{name} must be a number"))),
        }
    }
    match object.get("stop_sequences") {
        None | Some(Value::Null) => {}
        Some(Value::Array(items)) => {
            let mut stops = Vec::with_capacity(items.len());
            for item in items {
                let text = item.as_str()
                    .ok_or_else(|| bad("stop_sequences must be an array of strings"))?;
                stops.push(Value::String(text.to_string()));
            }
            body.insert("stop".to_string(), Value::Array(stops));
        }
        Some(_) => return Err(bad("stop_sequences must be an array of strings")),
    }
    match object.get("stream") {
        None | Some(Value::Null) => {}
        Some(Value::Bool(flag)) => { body.insert("stream".to_string(), Value::Bool(*flag)); }
        Some(_) => return Err(bad("stream must be a boolean")),
    }
    ChatRequest::parse(Value::Object(body))
}

pub(super) fn map_stop_reason(reason: Option<&str>) -> &'static str {
    match reason {
        Some("length") => "max_tokens",
        Some("tool_calls") | Some("tool_use") => "tool_use",
        _ => "end_turn",
    }
}

fn usage_u64(value: &Value, pointer: &str) -> u64 {
    value.pointer(pointer).and_then(Value::as_u64).unwrap_or(0)
}

/// Text carried by an upstream field.
///
/// Free upstreams answer with a plain string, with a block array, or with a
/// reasoning field; all three shapes end up as text here.
fn text_from(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .filter_map(|item| item.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .concat(),
        _ => String::new(),
    }
}

/// Reasoning carried by an upstream message, including the block form.
fn reasoning_from(entry: &Value) -> String {
    if let Some(value) = entry.get("reasoning") {
        let direct = text_from(value);
        if !direct.is_empty() {
            return direct;
        }
    }
    entry
        .get("reasoning_details")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    item.get("text")
                        .and_then(Value::as_str)
                        .or_else(|| item.get("reasoning").and_then(Value::as_str))
                })
                .collect::<Vec<_>>()
                .concat()
        })
        .unwrap_or_default()
}

/// An empty answer is an upstream failure, not a client one: it maps to
/// `502` so the ladder semantics (and the client's retry logic) stay intact.
pub(super) fn convert_completion(value: &Value, label: &str) -> Result<Value, ApiError> {
    let message = value.pointer("/choices/0/message");
    let mut content = String::new();
    let mut reasoning = String::new();
    if let Some(entry) = message {
        if let Some(text) = entry.get("content") {
            content = text_from(text);
        }
        reasoning = reasoning_from(entry);
    }
    let text = if !content.is_empty() { content } else { reasoning };
    if text.is_empty() {
        return Err(ApiError::new(StatusCode::BAD_GATEWAY, "api_error",
            "upstream completion has no text"));
    }
    let finish_reason = value.pointer("/choices/0/finish_reason").and_then(Value::as_str);
    Ok(json!({
        "id": format!("msg_{}", Identity::session()),
        "type": "message", "role": "assistant", "model": label,
        "content": [{"type": "text", "text": text}],
        "stop_reason": map_stop_reason(finish_reason),
        "stop_sequence": Value::Null,
        "usage": {
            "input_tokens": usage_u64(value, "/usage/prompt_tokens"),
            "output_tokens": usage_u64(value, "/usage/completion_tokens"),
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_string_becomes_leading_message() {
        let request = convert_request(&json!({
            "model": "auto", "system": "be terse",
            "messages": [{"role": "user", "content": "hi"}], "max_tokens": 64,
        }), "auto").expect("request");
        let messages = request.body["messages"].as_array().expect("messages");
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0]["role"], json!("system"));
        assert_eq!(messages[0]["content"], json!("be terse"));
        assert_eq!(messages[1]["role"], json!("user"));
    }
    #[test]
    fn content_blocks_are_concatenated() {
        let request = convert_request(&json!({
            "model": "auto",
            "system": [{"type": "text", "text": "rule one. "}, {"type": "text", "text": "rule two."}],
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "hello "}, {"type": "text", "text": "world"},
            ]}],
        }), "auto").expect("request");
        let messages = request.body["messages"].as_array().expect("messages");
        assert_eq!(messages[0]["content"], json!("rule one. rule two."));
        assert_eq!(messages[1]["content"], json!("hello world"));
    }
    #[test]
    fn image_block_is_rejected() {
        let err = convert_request(&json!({
            "model": "auto",
            "messages": [{"role": "user", "content": [{"type": "image", "source": {"type": "base64"}}]}],
        }), "auto").unwrap_err();
        assert!(matches!(err, Error::BadRequest(_)));
    }
    #[test]
    fn default_max_tokens_and_stop_sequences() {
        let request = convert_request(&json!({
            "model": "auto", "messages": [{"role": "user", "content": "hi"}],
            "stop_sequences": ["END", "STOP"],
        }), "auto").expect("request");
        assert_eq!(request.body["max_tokens"], json!(4096));
        assert_eq!(request.body["stop"], json!(["END", "STOP"]));
    }
    #[test]
    fn completion_is_rendered_as_anthropic_message() {
        let upstream = json!({
            "choices": [{
                "message": {"content": "hello", "reasoning": "hidden"},
                "finish_reason": "length",
            }],
            "usage": {"prompt_tokens": 7, "completion_tokens": 3},
        });
        let out = convert_completion(&upstream, "kilo/kilo-auto/free").expect("completion");
        let id = out["id"].as_str().expect("id");
        assert!(id.starts_with("msg_"), "{id}");
        assert_eq!(out["type"], json!("message"));
        assert_eq!(out["role"], json!("assistant"));
        assert_eq!(out["model"], json!("kilo/kilo-auto/free"));
        assert_eq!(out["content"][0]["type"], json!("text"));
        assert_eq!(out["content"][0]["text"], json!("hello"));
        assert_eq!(out["stop_reason"], json!("max_tokens"));
        assert_eq!(out["usage"]["input_tokens"], json!(7));
        assert_eq!(out["usage"]["output_tokens"], json!(3));
    }
    #[test]
    fn completion_falls_back_to_reasoning() {
        let upstream = json!({"choices": [{
            "message": {"content": "", "reasoning": "thought text"}, "finish_reason": "stop",
        }]});
        let out = convert_completion(&upstream, "oc/model").expect("completion");
        assert_eq!(out["content"][0]["text"], json!("thought text"));
        assert_eq!(out["stop_reason"], json!("end_turn"));
        assert_eq!(out["usage"]["input_tokens"], json!(0));
    }
    #[test]
    fn empty_completion_is_a_bad_gateway() {
        let upstream = json!({"choices": [{"message": {"content": ""}, "finish_reason": "stop"}]});
        let err = convert_completion(&upstream, "oc/model").unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_GATEWAY, "{err:?}");
    }
}
