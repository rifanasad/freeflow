//! Response-side undo for the OpenCode lane.
//!
//! The gate answers with server-sent events even when the caller asked for a
//! plain JSON completion, and it answers with the renamed tool names. This
//! module folds such a stream into one `chat.completion` object and maps the
//! tool names back to the caller's.

use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::error::{Error, Result};

/// Undo the tool rename on one upstream chunk.
pub fn rewrite_tool_names(value: &mut Value, aliases: &BTreeMap<String, String>) {
    if aliases.is_empty() {
        return;
    }
    let Some(choices) = value.get_mut("choices").and_then(Value::as_array_mut) else {
        return;
    };
    for choice in choices.iter_mut() {
        let Some(delta) = choice.get_mut("delta") else {
            continue;
        };
        let Some(calls) = delta.get_mut("tool_calls").and_then(Value::as_array_mut) else {
            continue;
        };
        for call in calls.iter_mut() {
            rewrite_call(call, aliases);
        }
    }
}

/// Map one delta tool-call element's function name back to the caller's.
fn rewrite_call(call: &mut Value, aliases: &BTreeMap<String, String>) {
    let Some(function) = call.get_mut("function").and_then(Value::as_object_mut) else {
        return;
    };
    let Some(name) = function.get("name").and_then(Value::as_str) else {
        return;
    };
    if let Some(caller) = aliases.get(name) {
        function.insert("name".to_string(), Value::String(caller.clone()));
    }
}

/// Fold a full SSE body into one `chat.completion` object.
///
/// An upstream answer with neither text nor tool calls is a failure, not an
/// empty success: it is reported as a retryable `502` so the ladder moves to
/// the next candidate.
pub fn completion_from_sse(
    body: &[u8],
    label: &str,
    aliases: &BTreeMap<String, String>,
) -> Result<Value> {
    let agg = crate::sse::aggregate_openai_sse(body);
    let text = if agg.content.is_empty() {
        agg.reasoning.clone()
    } else {
        agg.content.clone()
    };
    let mut tool_calls = merge_tool_calls(&agg.tool_calls);
    if !aliases.is_empty() {
        for call in &mut tool_calls {
            rewrite_call(call, aliases);
        }
    }
    if text.is_empty() && tool_calls.is_empty() {
        return Err(Error::Upstream {
            status: 502,
            message: "upstream completion has no text".to_string(),
        });
    }

    let message = json!({
        "role": "assistant",
        "content": if text.is_empty() { Value::Null } else { Value::String(text) },
        "tool_calls": if tool_calls.is_empty() { Value::Null } else { Value::Array(tool_calls) },
    });
    Ok(json!({
        "id": format!("chatcmpl-{}", crate::identity::Identity::session()),
        "object": "chat.completion",
        "created": crate::model::unix_now(),
        "model": agg.model.unwrap_or_else(|| label.to_string()),
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": agg.finish_reason.unwrap_or_else(|| "stop".to_string()),
        }],
        "usage": agg.usage.unwrap_or_else(|| json!({
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
        })),
    }))
}

/// One tool call being assembled from streamed fragments.
struct ToolCallAcc {
    index: u64,
    id: String,
    name: String,
    arguments: String,
}

/// Merge raw `delta.tool_calls` fragments into complete tool calls.
///
/// Fragments are grouped by their `index`; ids and names are taken from the
/// first fragment that carries them and argument strings are concatenated in
/// arrival order.
fn merge_tool_calls(fragments: &[Value]) -> Vec<Value> {
    let mut accs: Vec<ToolCallAcc> = Vec::new();
    for frag in fragments {
        let index = frag.get("index").and_then(Value::as_u64).unwrap_or(0);
        let pos = match accs.iter().position(|acc| acc.index == index) {
            Some(pos) => pos,
            None => {
                accs.push(ToolCallAcc {
                    index,
                    id: String::new(),
                    name: String::new(),
                    arguments: String::new(),
                });
                accs.len() - 1
            }
        };
        let acc = &mut accs[pos];
        if acc.id.is_empty() {
            if let Some(id) = frag.get("id").and_then(Value::as_str) {
                acc.id = id.to_string();
            }
        }
        if acc.name.is_empty() {
            if let Some(name) = frag.pointer("/function/name").and_then(Value::as_str) {
                acc.name = name.to_string();
            }
        }
        if let Some(args) = frag.pointer("/function/arguments").and_then(Value::as_str) {
            acc.arguments.push_str(args);
        }
    }
    accs.into_iter()
        .map(|acc| {
            json!({
                "index": acc.index,
                "id": if acc.id.is_empty() { Value::Null } else { Value::String(acc.id) },
                "type": "function",
                "function": {
                    "name": acc.name,
                    "arguments": acc.arguments,
                },
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sse(payloads: &[Value]) -> Vec<u8> {
        payloads
            .iter()
            .map(|payload| format!("data: {payload}\n\n"))
            .collect::<String>()
            .into_bytes()
    }

    #[test]
    fn text_stream_folds_into_a_completion() {
        let body = sse(&[
            json!({"model": "deepseek-v4.1-flash-free", "choices": [{"delta": {"content": "Hel"}}]}),
            json!({"choices": [{"delta": {"content": "lo"}, "finish_reason": "stop"}]}),
            json!({"choices": [], "usage": {"prompt_tokens": 4, "completion_tokens": 2}}),
        ]);
        let out = completion_from_sse(&body, "oc/m", &BTreeMap::new()).expect("completion");
        assert_eq!(out["object"], "chat.completion");
        assert_eq!(out["model"], "deepseek-v4.1-flash-free");
        assert_eq!(out["choices"][0]["message"]["content"], "hello");
        assert_eq!(out["choices"][0]["finish_reason"], "stop");
        assert_eq!(out["usage"]["completion_tokens"], 2);
        assert!(out["id"].as_str().unwrap().starts_with("chatcmpl-"));
    }

    #[test]
    fn reasoning_only_answer_is_text() {
        let body = sse(&[json!({"choices": [{"delta": {"reasoning": "thought"}}]})]);
        let out = completion_from_sse(&body, "oc/m", &BTreeMap::new()).expect("completion");
        assert_eq!(out["choices"][0]["message"]["content"], "thought");
    }

    #[test]
    fn no_text_and_no_tools_is_a_retryable_error() {
        let body = sse(&[json!({"choices": [{"delta": {}}]})]);
        let err = completion_from_sse(&body, "oc/m", &BTreeMap::new()).unwrap_err();
        assert!(matches!(err, Error::Upstream { status: 502, .. }), "{err:?}");
        assert!(err.retryable());
    }

    #[test]
    fn tool_call_fragments_merge_and_rename() {
        let body = sse(&[
            json!({"choices": [{"delta": {"tool_calls": [
                {"index": 0, "id": "c1", "type": "function",
                 "function": {"name": "read_client", "arguments": "{\"pat"}}
            ]}}]}),
            json!({"choices": [{"delta": {"tool_calls": [
                {"index": 0, "function": {"arguments": "h\":\"a\"}"}}
            ]}}]}),
            json!({"choices": [{"delta": {"tool_calls": [
                {"index": 1, "id": "c2", "type": "function",
                 "function": {"name": "shell_client", "arguments": "{}"}}
            ]}}]}),
        ]);
        let mut aliases = BTreeMap::new();
        aliases.insert("read_client".to_string(), "read".to_string());
        aliases.insert("shell_client".to_string(), "shell".to_string());
        let out = completion_from_sse(&body, "oc/m", &aliases).expect("completion");
        let calls = out["choices"][0]["message"]["tool_calls"]
            .as_array()
            .expect("calls");
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["function"]["name"], "read");
        assert_eq!(calls[0]["function"]["arguments"], "{\"path\":\"a\"}");
        assert_eq!(calls[1]["function"]["name"], "shell");
        assert!(out["choices"][0]["message"]["content"].is_null());
    }

    #[test]
    fn chunk_rewrite_maps_names_back() {
        let mut aliases = BTreeMap::new();
        aliases.insert("read_client".to_string(), "read".to_string());
        let mut chunk = json!({
            "choices": [{
                "delta": {
                    "tool_calls": [{"function": {"name": "read_client"}}]
                }
            }]
        });
        rewrite_tool_names(&mut chunk, &aliases);
        assert_eq!(
            chunk["choices"][0]["delta"]["tool_calls"][0]["function"]["name"],
            "read"
        );
    }
}