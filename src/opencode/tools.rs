//! The official OpenCode gate tool catalogue and the caller-tool rename.
//!
//! The free-tier gate rejects a payload that declares the same tool name
//! twice, so caller tools are renamed away from the official names before the
//! catalogue is merged in. The rename map is returned so the response path can
//! undo it.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use serde_json::{Map, Value};

/// The official gate tool catalogue.
const GATE_TOOLS: &str = include_str!("../../assets/agent_tools.json");

/// The official gate tools, parsed once.
fn gate_tools() -> &'static [Value] {
    static TOOLS: OnceLock<Vec<Value>> = OnceLock::new();
    TOOLS.get_or_init(|| {
        serde_json::from_str::<Value>(GATE_TOOLS)
            .ok()
            .and_then(|value| value.as_array().cloned())
            .unwrap_or_default()
    })
}

/// How many tools the official catalogue carries.
pub(crate) fn gate_tool_count() -> usize {
    gate_tools().len()
}

/// Merge the caller tools with the official catalogue.
///
/// Returns the upstream-name to caller-name map the response path needs.
pub(crate) fn inject_tools(object: &mut Map<String, Value>) -> BTreeMap<String, String> {
    let caller_tools = match object.get("tools") {
        Some(Value::Array(tools)) => tools.clone(),
        _ => Vec::new(),
    };
    let caller_had_tools = !caller_tools.is_empty();
    let mut aliases = BTreeMap::new();
    let mut present: Vec<String> = Vec::new();
    let mut merged: Vec<Value> =
        Vec::with_capacity(caller_tools.len() + gate_tools().len());

    for tool in &caller_tools {
        let Some(entry) = tool.as_object() else {
            continue;
        };
        let mut copy = entry.clone();
        let original = tool_name_in_map(&copy);
        if original.is_empty() {
            merged.push(Value::Object(copy));
            continue;
        }
        let renamed = rename_tool(&original, &caller_tools, &mut aliases);
        set_tool_name(&mut copy, &renamed);
        present.push(renamed.to_ascii_lowercase());
        merged.push(Value::Object(copy));
    }

    for tool in gate_tools() {
        let name = tool_name(tool);
        if name.is_empty()
            || present.iter().any(|seen| seen == &name.to_ascii_lowercase())
        {
            continue;
        }
        merged.push(tool.clone());
    }

    object.insert("tools".to_string(), Value::Array(merged));

    if !caller_had_tools {
        object.insert(
            "tool_choice".to_string(),
            Value::String("none".to_string()),
        );
    } else if let Some(Value::Object(choice)) = object.get("tool_choice").cloned() {
        let mut choice = choice;
        if let Some(function) = choice.get_mut("function").and_then(Value::as_object_mut) {
            if let Some(name) = function.get("name").and_then(Value::as_str) {
                let renamed = aliases
                    .iter()
                    .find(|(upstream, _)| *upstream == name)
                    .map(|(_, caller)| caller.clone())
                    .unwrap_or_else(|| name.to_string());
                function.insert("name".to_string(), Value::String(renamed));
            }
        }
        object.insert("tool_choice".to_string(), Value::Object(choice));
    }

    aliases
}

/// Pick the upstream name for a caller tool.
fn rename_tool(
    name: &str,
    caller_tools: &[Value],
    aliases: &mut BTreeMap<String, String>,
) -> String {
    let lower = name.to_ascii_lowercase();
    if lower.contains("terminal") {
        let mut alias = "run_command".to_string();
        let exec_exists = caller_tools
            .iter()
            .any(|tool| tool_name(tool).eq_ignore_ascii_case("exec_command"));
        if exec_exists {
            alias = "exec_command".to_string();
        }
        aliases.insert(alias.clone(), name.to_string());
        return alias;
    }
    if name == "read" {
        aliases.insert("read_client".to_string(), name.to_string());
        return "read_client".to_string();
    }
    if name == "shell" {
        aliases.insert("shell_client".to_string(), name.to_string());
        return "shell_client".to_string();
    }
    name.to_string()
}

/// Name of a tool, either flat or wrapped in a function object.
fn tool_name(tool: &Value) -> String {
    match tool.as_object() {
        Some(object) => tool_name_in_map(object),
        None => String::new(),
    }
}

/// Name from an already-extracted tool object.
fn tool_name_in_map(object: &Map<String, Value>) -> String {
    if let Some(function) = object.get("function").and_then(Value::as_object) {
        if let Some(name) = function.get("name").and_then(Value::as_str) {
            return name.trim().to_string();
        }
    }
    object
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default()
        .to_string()
}

/// Write a tool name back into the tool object.
fn set_tool_name(tool: &mut Map<String, Value>, name: &str) {
    if let Some(function) = tool.get_mut("function").and_then(Value::as_object_mut) {
        function.insert("name".to_string(), Value::String(name.to_string()));
        return;
    }
    tool.insert("name".to_string(), Value::String(name.to_string()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn terminal_tools_rename_to_run_command() {
        let mut aliases = BTreeMap::new();
        let tools = vec![json!({"type": "function", "function": {"name": "terminal"}})];
        let renamed = rename_tool("terminal", &tools, &mut aliases);
        assert_eq!(renamed, "run_command");
        assert_eq!(aliases.get("run_command").map(String::as_str), Some("terminal"));
    }

    #[test]
    fn exec_command_wins_over_run_command() {
        let mut aliases = BTreeMap::new();
        let tools = vec![
            json!({"function": {"name": "exec_command"}}),
            json!({"function": {"name": "terminal"}}),
        ];
        let renamed = rename_tool("terminal", &tools, &mut aliases);
        assert_eq!(renamed, "exec_command");
    }

    #[test]
    fn tool_name_reads_flat_and_wrapped_shapes() {
        assert_eq!(tool_name(&json!({"name": "read"})), "read");
        assert_eq!(
            tool_name(&json!({"function": {"name": "shell"}})),
            "shell"
        );
        assert_eq!(tool_name(&json!({"other": 1})), "");
    }

    #[test]
    fn gate_catalogue_has_the_official_tools() {
        let names: Vec<String> = gate_tools()
            .iter()
            .map(tool_name)
            .collect();
        assert!(names.contains(&"read".to_string()));
        assert!(names.contains(&"shell".to_string()));
        assert!(names.contains(&"edit".to_string()));
    }
}