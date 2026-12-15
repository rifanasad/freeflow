//! Pollinations anonymous lane: the last-resort free fallback.
//!
//! The anonymous Classic endpoint caps a request at 16,000 characters of
//! messages plus tools and answers `413` past it. [`compact`] rebuilds a body
//! into the small subset the endpoint accepts: one merged system prompt, the
//! most recent turns, orphaned tool traffic dropped, and prose clipped to fit.

mod slim;

use serde_json::{json, Map, Value};

/// Soft budget; the anonymous ceiling is 16,000 characters of messages plus
/// tools, so this leaves headroom for JSON escaping.
const PROMPT_TARGET: usize = 15_000;
/// Hard budget for the tighter pass.
const PROMPT_HARD_LIMIT: usize = 11_000;
const MAX_TAIL: usize = 8;
const HARD_MAX_TAIL: usize = 4;
const MESSAGE_CHARS: usize = 1_800;
const HARD_MESSAGE_CHARS: usize = 700;
const LATEST_CHARS: usize = 6_000;
const HARD_LATEST_CHARS: usize = 2_500;
const SYSTEM_CHARS: usize = 3_000;
const HARD_SYSTEM_CHARS: usize = 900;
/// Output ceiling the endpoint accepts.
const MAX_OUTPUT: u64 = 8_192;

/// Replaces trimmed system context; one short line because every character
/// counts against the budget.
const DIRECTIVE: &str = "Context is trimmed for this endpoint. Keep answers concise and use the offered tools when a task needs them.";

/// Rebuild a chat-completions body into the subset the anonymous endpoint
/// accepts. `hard` uses the tighter budgets.
pub fn compact(body: &Value, hard: bool) -> Value {
    let Some(object) = body.as_object() else {
        return body.clone();
    };
    let Some(Value::Array(raw_messages)) = object.get("messages") else {
        return body.clone();
    };

    let (messages, _) = compact_messages(raw_messages, hard);
    let tools = slim::compact_tools(object.get("tools"), hard);
    let limit = if hard { PROMPT_HARD_LIMIT } else { PROMPT_TARGET };
    let (messages, tools) = slim::fit(messages, tools, limit);

    let mut out = Map::new();
    if let Some(model) = object.get("model") {
        out.insert("model".to_string(), model.clone());
    }
    out.insert("messages".to_string(), Value::Array(messages));
    if let Some(stream) = object.get("stream") {
        out.insert("stream".to_string(), stream.clone());
    }
    for key in ["temperature", "top_p", "stop", "response_format"] {
        if let Some(value) = object.get(key) {
            out.insert(key.to_string(), value.clone());
        }
    }
    let max_tokens = object
        .get("max_tokens")
        .or_else(|| object.get("max_completion_tokens"));
    if let Some(max) = max_tokens {
        out.insert("max_tokens".to_string(), clamp_max_output(max));
    }
    if let Some(tools) = tools {
        out.insert("tools".to_string(), tools);
        if let Some(choice) = object.get("tool_choice") {
            out.insert("tool_choice".to_string(), choice.clone());
        }
    }
    Value::Object(out)
}

fn clamp_max_output(value: &Value) -> Value {
    match value.as_u64() {
        Some(number) => Value::from(number.min(MAX_OUTPUT)),
        None => value.clone(),
    }
}

/// Rebuild the messages array to fit: one merged (clipped) system prompt, the
/// most recent turns, orphaned tool traffic dropped.
fn compact_messages(raw: &[Value], hard: bool) -> (Vec<Value>, bool) {
    let (system_chars, message_chars, latest_chars, max_tail) = if hard {
        (HARD_SYSTEM_CHARS, HARD_MESSAGE_CHARS, HARD_LATEST_CHARS, HARD_MAX_TAIL)
    } else {
        (SYSTEM_CHARS, MESSAGE_CHARS, LATEST_CHARS, MAX_TAIL)
    };

    let mut system = String::new();
    let mut tail: Vec<Value> = Vec::new();
    for entry in raw {
        let Some(message) = entry.as_object() else { continue };
        let role = message.get("role").and_then(Value::as_str).unwrap_or("");
        if role.eq_ignore_ascii_case("system") || role.eq_ignore_ascii_case("developer") {
            let text = text_of(message.get("content"));
            if !text.is_empty() {
                if !system.is_empty() {
                    system.push('\n');
                }
                system.push_str(&text);
            }
            continue;
        }
        tail.push(entry.clone());
    }

    let mut trimmed = false;
    if tail.len() > max_tail {
        tail = tail[tail.len() - max_tail..].to_vec();
        trimmed = true;
    }
    // A kept window must not begin with a tool result whose call was dropped.
    while tail
        .first()
        .and_then(|entry| entry.get("role"))
        .and_then(Value::as_str)
        .is_some_and(|role| role.eq_ignore_ascii_case("tool"))
    {
        tail.remove(0);
        trimmed = true;
    }
    // An assistant tool_calls message with no kept result loses the calls.
    for index in 0..tail.len() {
        let is_assistant = tail[index]
            .get("role")
            .and_then(Value::as_str)
            .is_some_and(|role| role.eq_ignore_ascii_case("assistant"));
        let has_calls = tail[index].get("tool_calls").is_some();
        if !is_assistant || !has_calls {
            continue;
        }
        let has_result = tail[index + 1..].iter().any(|later| {
            later
                .get("role")
                .and_then(Value::as_str)
                .is_some_and(|role| role.eq_ignore_ascii_case("tool"))
        });
        if !has_result {
            if let Some(object) = tail[index].as_object_mut() {
                object.remove("tool_calls");
                trimmed = true;
            }
        }
    }

    let head_raw = system.trim().to_string();
    let (head_clip, head_clipped) = truncate(&head_raw, system_chars);
    let head = head_clip.trim().to_string();
    let trimmed = trimmed || head_clipped;
    let mut parts: Vec<String> = Vec::new();
    if trimmed || head.is_empty() {
        parts.push(DIRECTIVE.to_string());
    }
    if !head.is_empty() {
        parts.push(head);
    }

    let mut out: Vec<Value> = Vec::new();
    if !parts.is_empty() {
        out.push(json!({"role": "system", "content": parts.join("\n\n")}));
    }
    let last_index = tail.len().saturating_sub(1);
    for (index, entry) in tail.iter().enumerate() {
        let Some(message) = entry.as_object() else { continue };
        let limit = if index == last_index { latest_chars } else { message_chars };
        let content = text_of(message.get("content"));
        let mut clone = message.clone();
        clone.insert("content".to_string(), Value::String(truncate(&content, limit).0));
        out.push(Value::Object(clone));
    }
    (out, trimmed)
}

/// Flatten a message content field into plain text.
pub(crate) fn text_of(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|part| {
                part.get("text")
                    .and_then(Value::as_str)
                    .or_else(|| part.get("content").and_then(Value::as_str))
            })
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// Clip to `limit` runes, marking that a change happened.
pub(crate) fn truncate(text: &str, limit: usize) -> (String, bool) {
    let count = text.chars().count();
    if limit == 0 || count <= limit {
        return (text.to_string(), false);
    }
    let clipped: String = text.chars().take(limit).collect();
    (format!("{clipped}\n[truncated]"), true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn body() -> Value {
        json!({"model": "openai-fast", "messages": [{"role": "user", "content": "hi"}]})
    }

    #[test]
    fn merges_system_and_keeps_the_recent_window() {
        let mut messages = vec![json!({"role": "system", "content": "rule one"})];
        for index in 0..12 {
            messages.push(json!({"role": "user", "content": format!("turn {index}")}));
        }
        let request = json!({"model": "openai-fast", "messages": messages});
        let (out, trimmed) = compact_messages(request["messages"].as_array().unwrap(), false);
        assert!(trimmed);
        assert_eq!(out[0]["role"], "system");
        assert!(out[0]["content"].as_str().unwrap().contains("rule one"));
        // system + at most max_tail turns
        assert!(out.len() <= 1 + MAX_TAIL);
    }

    #[test]
    fn drops_a_leading_orphan_tool_result() {
        let messages = json!([
            {"role": "system", "content": "s"},
            {"role": "tool", "content": "orphan result"},
            {"role": "user", "content": "hello"}
        ]);
        let (out, _) = compact_messages(messages.as_array().unwrap(), false);
        assert!(out.iter().all(|entry| entry["role"] != "tool"));
        assert!(out.iter().any(|entry| entry["content"] == "hello"));
    }

    #[test]
    fn strips_orphan_assistant_tool_calls() {
        let messages = json!([
            {"role": "assistant", "content": null, "tool_calls": [{"id": "c1"}]},
            {"role": "user", "content": "next"}
        ]);
        let (out, trimmed) = compact_messages(messages.as_array().unwrap(), false);
        assert!(trimmed);
        let assistant = out.iter().find(|entry| entry["role"] == "assistant").unwrap();
        assert!(assistant.get("tool_calls").is_none());
    }

    #[test]
    fn keeps_tool_calls_that_have_a_result() {
        let messages = json!([
            {"role": "assistant", "content": null, "tool_calls": [{"id": "c1"}]},
            {"role": "tool", "tool_call_id": "c1", "content": "result"}
        ]);
        let (out, _) = compact_messages(messages.as_array().unwrap(), false);
        let assistant = out.iter().find(|entry| entry["role"] == "assistant").unwrap();
        assert!(assistant["tool_calls"].is_array());
    }

    #[test]
    fn compact_produces_a_minimal_fitting_body() {
        let mut messages = vec![json!({"role": "system", "content": "s"})];
        for index in 0..20 {
            messages.push(json!({"role": "user", "content": "x".repeat(500) + &format!(" {index}")}));
        }
        let request = json!({
            "model": "openai-fast",
            "messages": messages,
            "stream": true,
            "max_tokens": 99999,
            "temperature": 0.2,
            "unused_field": "drop me"
        });
        let out = compact(&request, false);
        assert_eq!(out["model"], "openai-fast");
        assert_eq!(out["stream"], true);
        assert_eq!(out["max_tokens"], json!(8192));
        assert_eq!(out["temperature"], json!(0.2));
        assert!(out.get("unused_field").is_none());
        let size = slim::json_size(&out["messages"]) + out.get("tools").map(slim::json_size).unwrap_or(0);
        assert!(size <= PROMPT_TARGET, "compacted size {size}");
    }
}