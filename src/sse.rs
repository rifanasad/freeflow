//! OpenAI chat-completions SSE aggregation.
//!
//! The OpenCode upstream lane always answers with `text/event-stream` in the
//! OpenAI dialect, even when the downstream client asked for a plain JSON
//! completion. This module folds such a body into the pieces needed to rebuild
//! one `chat.completion` object. The companion [`rewrite`] module rewrites
//! `data:` payloads on a live stream instead.

pub use rewrite::rewrite_stream;

mod rewrite;

use serde_json::Value;

/// Aggregated pieces of one streamed chat completion.
#[derive(Debug, Clone, Default)]
pub struct Aggregated {
    /// Concatenated assistant text from every chunk.
    pub content: String,
    /// Concatenated reasoning text from deltas and reasoning details.
    pub reasoning: String,
    /// Last non-empty `finish_reason` seen.
    pub finish_reason: Option<String>,
    /// First non-empty `model` seen.
    pub model: Option<String>,
    /// Last `usage` object seen.
    pub usage: Option<Value>,
    /// Every raw `delta.tool_calls` element, in arrival order.
    pub tool_calls: Vec<Value>,
}

/// Fold an OpenAI chat-completions SSE body into its aggregate.
///
/// Non-`data:` lines, malformed JSON payloads, empty payloads and the
/// `[DONE]` sentinel are ignored without failing.
pub fn aggregate_openai_sse(body: &[u8]) -> Aggregated {
    let text = String::from_utf8_lossy(body);
    let mut out = Aggregated::default();
    for line in text.lines() {
        let Some(rest) = line.strip_prefix("data:") else {
            continue;
        };
        let payload = rest.strip_prefix(' ').unwrap_or(rest).trim();
        if payload.is_empty() {
            continue;
        }
        if payload == "[DONE]" {
            break;
        }
        let Ok(chunk) = serde_json::from_str::<Value>(payload) else {
            continue;
        };
        if out.model.is_none() {
            out.model = chunk
                .get("model")
                .and_then(Value::as_str)
                .filter(|model| !model.is_empty())
                .map(str::to_owned);
        }
        if let Some(usage) = chunk.get("usage").filter(|value| value.is_object()) {
            out.usage = Some(usage.clone());
        }
        let Some(choice) = chunk
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|choices| choices.first())
        else {
            continue;
        };
        if let Some(delta) = choice.get("delta") {
            append_content(delta.get("content"), &mut out.content);
            if let Some(reasoning) = delta.get("reasoning").and_then(Value::as_str) {
                out.reasoning.push_str(reasoning);
            }
            append_reasoning_details(delta.get("reasoning_details"), &mut out.reasoning);
            if let Some(tool_calls) = delta.get("tool_calls").and_then(Value::as_array) {
                out.tool_calls.extend_from_slice(tool_calls);
            }
        }
        if let Some(message) = choice.get("message") {
            append_content(message.get("content"), &mut out.content);
        }
        let finish = choice
            .get("finish_reason")
            .and_then(Value::as_str)
            .filter(|reason| !reason.is_empty());
        if let Some(reason) = finish {
            out.finish_reason = Some(reason.to_owned());
        }
    }
    out
}

/// Append a string content field, or the `text` of each array part that has one.
fn append_content(value: Option<&Value>, out: &mut String) {
    match value {
        Some(Value::String(text)) => out.push_str(text),
        Some(Value::Array(parts)) => {
            for part in parts {
                if let Some(text) = part.get("text").and_then(Value::as_str) {
                    out.push_str(text);
                }
            }
        }
        _ => {}
    }
}

/// Append the `text` or `reasoning` string of each reasoning-detail element.
fn append_reasoning_details(value: Option<&Value>, out: &mut String) {
    let Some(details) = value.and_then(Value::as_array) else {
        return;
    };
    for detail in details {
        if let Some(text) = detail.get("text").and_then(Value::as_str) {
            out.push_str(text);
        } else if let Some(text) = detail.get("reasoning").and_then(Value::as_str) {
            out.push_str(text);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn body(payloads: &[&str]) -> Vec<u8> {
        let mut out = String::new();
        for payload in payloads {
            out.push_str("data: ");
            out.push_str(payload);
            out.push_str("\n\n");
        }
        out.into_bytes()
    }

    #[test]
    fn content_accumulates_across_chunks() {
        let a = json!({"model": "oc/m", "choices": [{"delta": {"content": "Hel"}}]}).to_string();
        let b = json!({"model": "other", "choices": [{"delta": {"content": "lo"}}]}).to_string();
        let agg = aggregate_openai_sse(&body(&[a.as_str(), b.as_str()]));
        assert_eq!(agg.content, "Hello");
        assert_eq!(agg.model.as_deref(), Some("oc/m"));
        assert_eq!(agg.reasoning, "");
        assert!(agg.finish_reason.is_none() && agg.usage.is_none() && agg.tool_calls.is_empty());
    }

    #[test]
    fn content_accepts_array_parts() {
        let chunk = json!({"choices": [{"delta": {"content": [
            {"type": "text", "text": "A"}, {"type": "output_text", "text": "B"}, {"type": "image"}]}}]})
        .to_string();
        assert_eq!(aggregate_openai_sse(&body(&[chunk.as_str()])).content, "AB");
    }

    #[test]
    fn reasoning_text_is_accumulated() {
        let a = json!({"choices": [{"delta": {"reasoning": "think "}}]}).to_string();
        let b = json!({"choices": [{"delta": {"reasoning_details": [
            {"text": "more"}, {"reasoning": " still"}]}}]})
        .to_string();
        let agg = aggregate_openai_sse(&body(&[a.as_str(), b.as_str()]));
        assert_eq!(agg.reasoning, "think more still");
    }

    #[test]
    fn finish_reason_keeps_last_non_empty() {
        let a = json!({"choices": [{"delta": {}, "finish_reason": "length"}]}).to_string();
        let b = json!({"choices": [{"delta": {}, "finish_reason": "stop"}]}).to_string();
        let c = json!({"choices": [{"delta": {}, "finish_reason": ""}]}).to_string();
        let agg = aggregate_openai_sse(&body(&[a.as_str(), b.as_str(), c.as_str()]));
        assert_eq!(agg.finish_reason.as_deref(), Some("stop"));
    }

    #[test]
    fn usage_is_kept() {
        let a = json!({"choices": [], "usage": {"prompt_tokens": 3}}).to_string();
        let b = json!({"choices": [], "usage": {"prompt_tokens": 5, "completion_tokens": 2}}).to_string();
        let agg = aggregate_openai_sse(&body(&[a.as_str(), b.as_str()]));
        assert_eq!(agg.usage, Some(json!({"prompt_tokens": 5, "completion_tokens": 2})));
    }

    #[test]
    fn done_marker_is_ignored() {
        let chunk = json!({"choices": [{"delta": {"content": "ok"}}]}).to_string();
        let agg = aggregate_openai_sse(&body(&[chunk.as_str(), "[DONE]"]));
        assert_eq!(agg.content, "ok");
        assert!(agg.model.is_none());
    }

    #[test]
    fn malformed_and_non_data_lines_are_ignored() {
        let raw = concat!(
            "event: message\r\n",
            ": keep-alive\r\n",
            "data: {not json\r\n",
            "data:\r\n",
            "data:   \r\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"still\"}}]}\r\n",
        );
        assert_eq!(aggregate_openai_sse(raw.as_bytes()).content, "still");
    }

    #[test]
    fn tool_calls_are_collected() {
        let call = |id: &str| json!({"choices": [{"delta": {"tool_calls": [
            {"index": 0, "id": id, "type": "function", "function": {"name": "ping", "arguments": "{"}}]}}]})
        .to_string();
        let a = call("call_1");
        let b = call("call_2");
        let agg = aggregate_openai_sse(&body(&[a.as_str(), b.as_str()]));
        assert_eq!(agg.tool_calls.len(), 2);
        assert_eq!(agg.tool_calls[0]["id"], json!("call_1"));
        assert_eq!(agg.tool_calls[1]["id"], json!("call_2"));
    }

    #[test]
    fn empty_body_returns_default() {
        let agg = aggregate_openai_sse(b"");
        assert_eq!(agg.content, "");
        assert_eq!(agg.reasoning, "");
        assert!(agg.finish_reason.is_none() && agg.model.is_none());
        assert!(agg.usage.is_none() && agg.tool_calls.is_empty());
    }

    #[test]
    fn message_content_is_aggregated() {
        let chunk = json!({"choices": [{
            "message": {"role": "assistant", "content": "full answer"}, "finish_reason": "stop"}]})
        .to_string();
        let agg = aggregate_openai_sse(&body(&[chunk.as_str()]));
        assert_eq!(agg.content, "full answer");
        assert_eq!(agg.finish_reason.as_deref(), Some("stop"));
    }
}