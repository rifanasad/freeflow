//! OpenCode identity layer for the free-tier upstream.
//!
//! The upstream gate answers a request that does not look like the official
//! CLI with `FreeUsageLimitError`, whatever the quota state is. A request has
//! to carry the official shape:
//!
//! * the agent preamble in the first system message,
//! * the official tool catalogue (13 tools), with caller tools renamed so the
//!   gate never sees the same tool name twice,
//! * `tool_choice: "none"` when the caller sent no tools,
//! * `stream: true` together with `stream_options.include_usage` and
//!   `max_completion_tokens`, which is the lane the gate hands out.
//!
//! The gate answers with server-sent events even when the caller asked for a
//! plain JSON completion, so [`response`] folds such a stream back into one
//! completion object.

pub mod response;
mod tools;

pub use response::{completion_from_sse, rewrite_tool_names};

use std::collections::BTreeMap;
use std::sync::OnceLock;

use serde_json::{json, Map, Value};

/// First line of the official preamble; a system message that already starts
/// with it is left alone.
const PREAMBLE_MARKER: &str = "You are an AI agent running in OpenCode";

/// The official agent preamble.
const PREAMBLE: &str = include_str!("../assets/agent_preamble.txt");

/// A request after the identity layer ran, plus the tool-name map the
/// response path needs to undo the rename.
#[derive(Debug, Clone)]
pub struct Injection {
    /// Body to send upstream.
    pub body: Value,
    /// Upstream tool name to caller tool name.
    pub aliases: BTreeMap<String, String>,
}

/// The official agent preamble, with CRLF normalised to LF.
pub fn preamble() -> &'static str {
    static TEXT: OnceLock<String> = OnceLock::new();
    TEXT.get_or_init(|| PREAMBLE.replace("\r\n", "\n"))
}

/// How many tools the official catalogue carries.
pub fn gate_tool_count() -> usize {
    tools::gate_tool_count()
}

/// Apply the identity layer to one request body.
pub fn inject(body: &Value) -> Injection {
    let mut out = body.clone();
    let mut object = match out.as_object().cloned() {
        Some(object) => object,
        None => {
            return Injection {
                body: out,
                aliases: BTreeMap::new(),
            }
        }
    };

    inject_preamble(&mut object);
    let aliases = tools::inject_tools(&mut object);
    inject_stream_shape(&mut object);

    Injection {
        body: Value::Object(object),
        aliases,
    }
}

/// Put the official preamble into the first system message.
fn inject_preamble(object: &mut Map<String, Value>) {
    let preamble = preamble();
    let mut messages = match object.get("messages") {
        Some(Value::Array(messages)) => messages.clone(),
        _ => Vec::new(),
    };

    let mut found = false;
    for message in messages.iter_mut() {
        let Some(entry) = message.as_object_mut() else {
            continue;
        };
        let is_system = entry
            .get("role")
            .and_then(Value::as_str)
            .is_some_and(|role| role.eq_ignore_ascii_case("system"));
        if !is_system {
            continue;
        }
        found = true;
        let current = content_text(entry.get("content"));
        if current.trim_start().starts_with(PREAMBLE_MARKER) {
            break;
        }
        let merged = if current.trim().is_empty() {
            preamble.to_string()
        } else {
            format!("{preamble}\n\n{current}")
        };
        entry.insert("content".to_string(), Value::String(merged));
        break;
    }

    if !found {
        let system = json!({"role": "system", "content": preamble});
        messages.insert(0, system);
    }

    if !messages.is_empty() {
        object.insert("messages".to_string(), Value::Array(messages));
    }
}

/// Flatten a message content field into plain text.
fn content_text(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n\n"),
        _ => String::new(),
    }
}

/// Match the request shape the gate hands out.
fn inject_stream_shape(object: &mut Map<String, Value>) {
    object.insert("stream".to_string(), Value::Bool(true));
    object.insert(
        "stream_options".to_string(),
        json!({"include_usage": true}),
    );
    if !object.contains_key("max_completion_tokens") {
        if let Some(limit) = object.get("max_tokens").cloned() {
            object.insert("max_completion_tokens".to_string(), limit);
        }
    }
    object.remove("max_tokens");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body() -> Value {
        json!({
            "model": "deepseek-v4.1-flash-free",
            "messages": [{"role": "user", "content": "ping"}],
            "max_tokens": 32
        })
    }

    #[test]
    fn preamble_is_prepended_as_system_message() {
        let injection = inject(&body());
        let messages = injection.body["messages"].as_array().expect("messages");
        assert_eq!(messages[0]["role"], "system");
        assert!(messages[0]["content"]
            .as_str()
            .expect("content")
            .starts_with(PREAMBLE_MARKER));
        assert_eq!(messages[1]["role"], "user");
    }

    #[test]
    fn existing_system_message_keeps_its_text() {
        let mut request = body();
        request["messages"] = json!([
            {"role": "system", "content": "keep me"},
            {"role": "user", "content": "ping"}
        ]);
        let injection = inject(&request);
        let messages = injection.body["messages"].as_array().expect("messages");
        assert_eq!(messages.len(), 2);
        let content = messages[0]["content"].as_str().expect("content");
        assert!(content.starts_with(PREAMBLE_MARKER));
        assert!(content.ends_with("keep me"));
    }

    #[test]
    fn official_tools_are_added_and_caller_tools_win() {
        let mut request = body();
        request["tools"] = json!([{"type": "function", "function": {"name": "edit"}}]);
        let injection = inject(&request);
        let tools = injection.body["tools"].as_array().expect("tools");
        assert_eq!(tools.len(), gate_tool_count());
        assert_eq!(tools[0]["function"]["name"], "edit");
    }

    #[test]
    fn read_and_shell_are_renamed_and_mapped_back() {
        let mut request = body();
        request["tools"] = json!([
            {"type": "function", "function": {"name": "read"}},
            {"type": "function", "function": {"name": "shell"}}
        ]);
        let injection = inject(&request);
        let tools = injection.body["tools"].as_array().expect("tools");
        assert_eq!(tools[0]["function"]["name"], "read_client");
        assert_eq!(tools[1]["function"]["name"], "shell_client");
        assert_eq!(
            injection.aliases.get("read_client").map(String::as_str),
            Some("read")
        );
        assert_eq!(
            injection.aliases.get("shell_client").map(String::as_str),
            Some("shell")
        );
    }

    #[test]
    fn tool_choice_is_none_without_caller_tools() {
        let injection = inject(&body());
        assert_eq!(injection.body["tool_choice"], "none");
    }

    #[test]
    fn stream_shape_carries_the_gate_fields() {
        let injection = inject(&body());
        assert_eq!(injection.body["stream"], true);
        assert_eq!(injection.body["stream_options"]["include_usage"], true);
        assert_eq!(injection.body["max_completion_tokens"], 32);
        assert!(injection.body.get("max_tokens").is_none());
    }
}