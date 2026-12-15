//! The OpenAI-to-Anthropic SSE state machine.

use serde_json::{json, Value};

use crate::anthropic::convert::map_stop_reason;
use crate::identity::Identity;

/// Upper bound on buffered, unterminated SSE text before it is dropped.
const MAX_PENDING_BYTES: usize = 1024 * 1024;

/// Translates OpenAI chat-completion SSE into Anthropic message events.
///
/// Pure state machine: feed text chunks with [`SseTranslator::push`], drain the
/// closing events with [`SseTranslator::finish`]. Each returned string is one
/// complete `event: <name>\ndata: <json>\n\n` block.
pub(super) struct SseTranslator {
    pending: String,
    event_data: String,
    started: bool,
    stopped: bool,
    output_tokens: u64,
    finish_reason: Option<String>,
    model: String,
    id: String,
}

impl SseTranslator {
    pub(super) fn new(model: String) -> Self {
        Self {
            pending: String::new(), event_data: String::new(), started: false, stopped: false,
            output_tokens: 0, finish_reason: None, model,
            id: format!("msg_{}", Identity::session()),
        }
    }

    pub(super) fn push(&mut self, chunk: &str) -> Vec<String> {
        if self.stopped {
            return Vec::new();
        }
        if self.pending.len().saturating_add(chunk.len()) > MAX_PENDING_BYTES {
            self.pending.clear();
            self.event_data.clear();
        }
        self.pending.push_str(chunk);
        self.process_lines()
    }

    pub(super) fn finish(&mut self) -> Vec<String> {
        if self.stopped {
            return Vec::new();
        }
        let mut out = Vec::new();
        if !self.pending.is_empty() {
            self.pending.push('\n');
            out.extend(self.process_lines());
        }
        if !self.stopped {
            out.extend(self.flush_event());
        }
        out.extend(self.emit_stop());
        out
    }

    fn process_lines(&mut self) -> Vec<String> {
        let mut out = Vec::new();
        while let Some(index) = self.pending.find('\n') {
            let line = self.pending[..index].trim_end_matches('\r').to_string();
            self.pending.drain(..=index);
            if line.is_empty() {
                out.extend(self.flush_event());
                if self.stopped {
                    break;
                }
            } else if let Some(rest) = line.strip_prefix("data:") {
                let data = match rest.strip_prefix(' ') {
                    Some(data) => data,
                    None => rest,
                };
                if !self.event_data.is_empty() {
                    self.event_data.push('\n');
                }
                self.event_data.push_str(data);
            }
        }
        out
    }

    fn flush_event(&mut self) -> Vec<String> {
        let data = std::mem::take(&mut self.event_data);
        let trimmed = data.trim();
        if trimmed.is_empty() || self.stopped {
            return Vec::new();
        }
        if trimmed == "[DONE]" {
            return self.emit_stop();
        }
        match serde_json::from_str::<Value>(trimmed) {
            Ok(value) => self.handle_value(&value),
            Err(_) => Vec::new(),
        }
    }

    fn handle_value(&mut self, value: &Value) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(tokens) = value
            .get("usage")
            .and_then(|usage| usage.get("completion_tokens"))
            .and_then(Value::as_u64)
        {
            self.output_tokens = tokens;
        }
        let choice = match value
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|choices| choices.first())
        {
            Some(choice) => choice,
            None => return out,
        };
        if let Some(reason) = choice
            .get("finish_reason")
            .and_then(Value::as_str)
            .filter(|reason| !reason.is_empty())
        {
            self.finish_reason = Some(reason.to_string());
        }
        let delta = choice
            .get("delta")
            .and_then(|delta| delta.get("content"))
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty());
        let message = choice
            .get("message")
            .and_then(|message| message.get("content"))
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty());
        let Some(text) = delta.or(message) else {
            return out;
        };
        if !self.started {
            out.extend(self.emit_start());
        }
        let payload = json!({
            "type": "content_block_delta", "index": 0,
            "delta": {"type": "text_delta", "text": text},
        });
        out.push(sse_event("content_block_delta", &payload));
        out
    }

    fn emit_start(&mut self) -> Vec<String> {
        if self.started {
            return Vec::new();
        }
        let message = json!({
            "id": self.id.as_str(), "type": "message", "role": "assistant",
            "model": self.model.as_str(), "content": [],
            "stop_reason": Value::Null, "stop_sequence": Value::Null,
            "usage": {"input_tokens": 0, "output_tokens": 0},
        });
        let start = json!({"type": "message_start", "message": message});
        let block = json!({
            "type": "content_block_start", "index": 0,
            "content_block": {"type": "text", "text": ""},
        });
        self.started = true;
        vec![
            sse_event("message_start", &start),
            sse_event("content_block_start", &block),
        ]
    }

    fn emit_stop(&mut self) -> Vec<String> {
        if self.stopped {
            return Vec::new();
        }
        let mut out = self.emit_start();
        out.push(sse_event(
            "content_block_stop",
            &json!({"type": "content_block_stop", "index": 0}),
        ));
        let payload = json!({
            "type": "message_delta",
            "delta": {
                "stop_reason": map_stop_reason(self.finish_reason.as_deref()),
                "stop_sequence": Value::Null,
            },
            "usage": {"output_tokens": self.output_tokens},
        });
        out.push(sse_event("message_delta", &payload));
        out.push(sse_event("message_stop", &json!({"type": "message_stop"})));
        self.stopped = true;
        out
    }
}

fn sse_event(name: &str, payload: &Value) -> String {
    format!("event: {name}\ndata: {payload}\n\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta_chunk(content: &str) -> String {
        format!("data: {}\n\n", json!({"choices": [{"delta": {"content": content}}]}))
    }

    #[test]
    fn translator_emits_start_and_delta() {
        let mut translator = SseTranslator::new("kilo/kilo-auto/free".to_string());
        let events = translator.push(&delta_chunk("Hel"));
        assert_eq!(events.len(), 3, "{events:?}");
        assert!(events[0].starts_with("event: message_start\ndata: "));
        assert!(events[0].contains("\"type\":\"message_start\""));
        assert!(events[1].starts_with("event: content_block_start\ndata: "));
        assert!(events[2].starts_with("event: content_block_delta\ndata: "));
        assert!(events[2].contains("\"text\":\"Hel\""));
    }

    #[test]
    fn translator_buffers_chunks_split_mid_event() {
        let mut translator = SseTranslator::new("kilo/kilo-auto/free".to_string());
        let line = delta_chunk("Hello world");
        let (head, tail) = line.split_at(12);
        let mut events = translator.push(head);
        assert!(events.is_empty(), "{events:?}");
        events.extend(translator.push(tail));
        let deltas: Vec<&String> = events.iter()
            .filter(|event| event.starts_with("event: content_block_delta\n")).collect();
        assert_eq!(deltas.len(), 1, "{events:?}");
        assert!(deltas[0].contains("\"text\":\"Hello world\""));
    }

    #[test]
    fn translator_closes_on_done_and_finish() {
        let mut translator = SseTranslator::new("kilo/kilo-auto/free".to_string());
        let chunk = format!("data: {}\n\n", json!({"choices": [{
            "delta": {"content": "Hi"}, "finish_reason": "length",
        }]}));
        assert_eq!(translator.push(&chunk).len(), 3);
        let mut events = translator.push("data: [DONE]\n\n");
        events.extend(translator.finish());
        let names: Vec<&str> = events.iter().filter_map(|e| e.lines().next()).collect();
        assert_eq!(names, vec![
            "event: content_block_stop",
            "event: message_delta",
            "event: message_stop",
        ]);
        let delta = events.iter().find(|event| event.starts_with("event: message_delta")).expect("message_delta");
        assert!(delta.contains("\"stop_reason\":\"max_tokens\""), "{delta}");
        assert!(delta.contains("\"output_tokens\":0"), "{delta}");
    }
}
