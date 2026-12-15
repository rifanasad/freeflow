//! Tool-schema slimming and the final budget fit for the Pollinations lane.

use serde_json::{Map, Value};

use super::{text_of, truncate};

/// Tool description clip for the soft fit pass.
const TOOL_DESC_SOFT: usize = 200;
/// Tool description clip for the hard pass.
const TOOL_DESC_HARD: usize = 60;

/// Clip tool prose for a hard pass; the soft pass keeps tools untouched.
pub(crate) fn compact_tools(raw: Option<&Value>, hard: bool) -> Option<Value> {
    let raw = raw?;
    if raw.is_null() {
        return None;
    }
    if !hard {
        return Some(raw.clone());
    }
    Some(slim_tools(raw, TOOL_DESC_HARD))
}

/// Clip tool descriptions and schema prose without dropping any offered tool.
pub(crate) fn slim_tools(raw: &Value, desc_limit: usize) -> Value {
    let Some(list) = raw.as_array() else {
        return raw.clone();
    };
    if list.is_empty() {
        return raw.clone();
    }
    let mut out = Vec::with_capacity(list.len());
    for entry in list {
        let Some(tool) = entry.as_object() else {
            out.push(entry.clone());
            continue;
        };
        let mut clone = Map::new();
        for (key, value) in tool {
            if key != "function" {
                clone.insert(key.clone(), value.clone());
            }
        }
        let Some(function) = tool.get("function").and_then(Value::as_object) else {
            out.push(Value::Object(clone));
            continue;
        };
        let mut slim = Map::new();
        for (key, value) in function {
            match key.as_str() {
                "description" => {
                    let text = text_of(Some(value)).trim().to_string();
                    if !text.is_empty() {
                        slim.insert(key.clone(), Value::String(truncate(&text, desc_limit).0));
                    }
                }
                "parameters" => {
                    slim.insert(key.clone(), slim_schema_value(value, desc_limit));
                }
                "name" | "strict" => {
                    slim.insert(key.clone(), value.clone());
                }
                _ => {}
            }
        }
        clone.insert("function".to_string(), Value::Object(slim));
        out.push(Value::Object(clone));
    }
    Value::Array(out)
}

/// Recursively clip prose inside a JSON schema, keeping the structural shape.
fn slim_schema_value(value: &Value, desc_limit: usize) -> Value {
    match value {
        Value::Object(node) => {
            let mut out = Map::new();
            for (key, child) in node {
                match key.as_str() {
                    "description" | "title" | "$comment" => {
                        let text = text_of(Some(child)).trim().to_string();
                        if text.is_empty() {
                            continue;
                        }
                        out.insert(key.clone(), Value::String(truncate(&text, desc_limit).0));
                    }
                    "$schema" | "examples" | "default" => {}
                    _ => {
                        out.insert(key.clone(), slim_schema_value(child, desc_limit));
                    }
                }
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| slim_schema_value(item, desc_limit))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Trim until messages plus tools fit the character budget. Tools are never
/// dropped; the sacrifice order is tool prose, then old turns, then the newest
/// message's body, which is halved and never removed.
pub(crate) fn fit(
    messages: Vec<Value>,
    tools: Option<Value>,
    limit: usize,
) -> (Vec<Value>, Option<Value>) {
    let mut messages = messages;
    let mut tools = tools;
    // Takes the values as parameters rather than capturing them, so the
    // borrow ends before each mutation below.
    let over = |m: &[Value], t: &Option<Value>| total_size(m, t) > limit;
    if !over(&messages, &tools) {
        return (messages, tools);
    }
    if tools.is_some() {
        for desc in [TOOL_DESC_SOFT, TOOL_DESC_HARD, 16] {
            if !over(&messages, &tools) {
                break;
            }
            let current = tools.as_ref().map(json_size).unwrap_or(0);
            let slim = slim_tools(tools.as_ref().expect("guarded by is_some"), desc);
            if json_size(&slim) < current {
                tools = Some(slim);
            }
        }
    }
    while over(&messages, &tools) && messages.len() > 2 {
        messages.remove(1);
    }
    while over(&messages, &tools) && !messages.is_empty() {
        let Some(last) = messages.last_mut().and_then(Value::as_object_mut) else {
            break;
        };
        let content = text_of(last.get("content"));
        let runes = content.chars().count();
        if runes <= 200 {
            break;
        }
        let (clipped, changed) = truncate(&content, runes / 2);
        if !changed {
            break;
        }
        last.insert("content".to_string(), Value::String(clipped));
    }
    (messages, tools)
}

fn total_size(messages: &[Value], tools: &Option<Value>) -> usize {
    serde_json::to_vec(messages).map(|bytes| bytes.len()).unwrap_or(0)
        + tools.as_ref().map(json_size).unwrap_or(0)
}

/// Serialized size in bytes, the unit the endpoint ceiling is counted in.
pub(crate) fn json_size(value: &Value) -> usize {
    serde_json::to_vec(value).map(|bytes| bytes.len()).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn slim_tools_clips_descriptions_and_keeps_names() {
        let tools = json!([
            {"type": "function", "function": {
                "name": "read",
                "description": "d".repeat(500),
                "parameters": {"type": "object", "properties": {"p": {"type": "string", "description": "e".repeat(300)}}, "examples": [1]}
            }}
        ]);
        let slim = slim_tools(&tools, 60);
        let function = &slim[0]["function"];
        assert_eq!(function["name"], "read");
        assert!(function["description"].as_str().unwrap().chars().count() <= 75);
        assert!(function["parameters"]["properties"]["p"]["description"]
            .as_str()
            .unwrap()
            .chars()
            .count() <= 75);
        assert!(function["parameters"].get("examples").is_none());
    }

    #[test]
    fn soft_pass_keeps_tools_untouched() {
        let tools = json!([{"function": {"name": "x", "description": "y".repeat(500)}}]);
        assert_eq!(compact_tools(Some(&tools), false), Some(tools));
    }

    #[test]
    fn fit_drops_old_turns_until_it_fits() {
        let messages = vec![
            json!({"role": "system", "content": "s"}),
            json!({"role": "user", "content": "a".repeat(2000)}),
            json!({"role": "user", "content": "b".repeat(2000)}),
            json!({"role": "user", "content": "c".repeat(2000)}),
        ];
        let (fitted, _) = fit(messages, None, 3000);
        assert!(total_size(&fitted, &None) <= 3000);
        assert!(fitted.len() < 4);
        assert_eq!(fitted[0]["role"], "system");
    }

    #[test]
    fn fit_halves_the_newest_message_as_a_last_resort() {
        let messages = vec![
            json!({"role": "system", "content": "s"}),
            json!({"role": "user", "content": "z".repeat(1500)}),
        ];
        let (fitted, _) = fit(messages, None, 1200);
        assert!(total_size(&fitted, &None) <= 1200);
        assert_eq!(fitted.len(), 2);
    }
}