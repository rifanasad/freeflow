//! Anthropic Messages API compatibility layer: `POST /v1/messages` converts
//! Anthropic requests to OpenAI chat-completions, runs them through
//! [`crate::dispatch`], and renders responses back in Anthropic form.

use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use bytes::BytesMut;
use futures_util::stream::{self, StreamExt};
use serde_json::{json, Map, Value};

use crate::app::App;
use crate::dispatch;
use crate::error::Error;
use crate::identity::Identity;
use crate::model::{ChatRequest, AUTO_MODEL};

/// `max_tokens` default when the client omits the field.
const DEFAULT_MAX_TOKENS: u64 = 4096;
/// Upper bound on buffered, unterminated SSE text before it is dropped.
const MAX_PENDING_BYTES: usize = 1024 * 1024;

/// Build the Anthropic compatibility router exposing `POST /v1/messages`.
pub fn router(app: Arc<App>) -> Router {
    Router::new().route("/v1/messages", post(messages)).with_state(app)
}

/// Error rendered in the Anthropic envelope.
#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    kind: &'static str,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, kind: &'static str, message: impl Into<String>) -> Self {
        Self { status, kind, message: message.into() }
    }

    fn response(self) -> Response {
        let Self { status, kind, message } = self;
        let payload = json!({"type": "error", "error": {"type": kind, "message": message}});
        let mut response = Response::new(Body::from(payload.to_string()));
        *response.status_mut() = status;
        response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        response
    }
}

impl From<Error> for ApiError {
    fn from(err: Error) -> Self {
        let message = err.to_string();
        match err {
            Error::BadRequest(_) => Self::new(StatusCode::BAD_REQUEST, "invalid_request_error", message),
            Error::UnknownModel(_) => Self::new(StatusCode::NOT_FOUND, "not_found_error", message),
            Error::Upstream { status, .. } => {
                let kind = if status == 429 { "rate_limit_error" } else { "api_error" };
                Self::new(
                    StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                    kind,
                    message,
                )
            }
            Error::Transport(_) | Error::Timeout(_) | Error::Io(_) | Error::Exhausted(_) => Self::new(
                StatusCode::from_u16(529).unwrap_or(StatusCode::SERVICE_UNAVAILABLE),
                "overloaded_error",
                message,
            ),
            Error::Config(_) => Self::new(StatusCode::INTERNAL_SERVER_ERROR, "api_error", message),
            Error::Json(_) => Self::new(StatusCode::BAD_GATEWAY, "api_error", message),
            Error::Unauthorized => Self::new(StatusCode::UNAUTHORIZED, "invalid_request_error", message),
        }
    }
}

fn bad(message: impl Into<String>) -> Error {
    Error::BadRequest(message.into())
}

async fn messages(State(app): State<Arc<App>>, body: Bytes) -> Response {
    app.metrics.request_started();
    match handle(&app, body).await {
        Ok(response) => {
            app.metrics.request_ok();
            response
        }
        Err(err) => {
            app.metrics.request_failed();
            err.response()
        }
    }
}

async fn handle(app: &Arc<App>, body: Bytes) -> Result<Response, ApiError> {
    let value: Value = serde_json::from_slice(&body)
        .map_err(|err| bad(format!("invalid JSON body: {err}")))?;
    let requested = requested_model(&value)?;
    let config = app.config().await;
    let model = match app.catalog.resolve(&requested, &config) {
        Ok(candidates) if !candidates.is_empty() => requested,
        _ => AUTO_MODEL.to_string(),
    };
    let request = convert_request(&value, &model)?;
    if request.stream {
        let streamed = dispatch::stream(app, &request).await?;
        app.metrics.stream_committed();
        return Ok(build_stream_response(streamed));
    }
    let completed = dispatch::complete(app, &request).await?;
    let upstream: Value = serde_json::from_slice(&completed.body).map_err(Error::Json)?;
    let payload = convert_completion(&upstream, &completed.label)?;
    Ok(build_json_response(completed.status, &payload, &completed.label, Some(completed.cached)))
}

fn requested_model(value: &Value) -> Result<String, Error> {
    match value.get("model") {
        None | Some(Value::Null) => Ok(AUTO_MODEL.to_string()),
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() { Ok(AUTO_MODEL.to_string()) } else { Ok(trimmed.to_string()) }
        }
        Some(_) => Err(bad("model must be a string")),
    }
}

fn join_text_blocks(blocks: &[Value], context: &str) -> Result<String, Error> {
    let mut text = String::new();
    for block in blocks {
        let entry = block.as_object()
            .ok_or_else(|| bad(format!("{context} content blocks must be objects")))?;
        let kind = match entry.get("type").and_then(Value::as_str) {
            Some(kind) => kind,
            None => "unknown",
        };
        if kind != "text" {
            return Err(bad(format!("unsupported {context} block type: {kind}")));
        }
        let part = entry.get("text").and_then(Value::as_str)
            .ok_or_else(|| bad(format!("{context} text block needs a string text")))?;
        text.push_str(part);
    }
    Ok(text)
}

fn convert_request(value: &Value, model: &str) -> Result<ChatRequest, Error> {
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

fn map_stop_reason(reason: Option<&str>) -> &'static str {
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
    match entry.get("reasoning") {
        Some(value) => {
            let direct = text_from(value);
            if !direct.is_empty() {
                return direct;
            }
        }
        None => {}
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

fn convert_completion(value: &Value, label: &str) -> Result<Value, ApiError> {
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
        return Err(ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "api_error",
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

fn build_json_response(status: StatusCode, payload: &Value, label: &str, cached: Option<bool>) -> Response {
    let mut response = Response::new(Body::from(payload.to_string()));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if let Ok(value) = HeaderValue::from_str(label) { headers.insert("x-freeflow-model", value); }
    if let Some(cached) = cached {
        let flag = if cached { "hit" } else { "miss" };
        headers.insert("x-freeflow-cache", HeaderValue::from_static(flag));
    }
    response
}

fn sse_bytes(events: Vec<String>) -> Bytes {
    Bytes::from(events.concat())
}

fn build_stream_response(streamed: dispatch::Streamed) -> Response {
    let dispatch::Streamed { status, body, label, .. } = streamed;
    let initial = (body.into_data_stream(), SseTranslator::new(label.clone()), BytesMut::new());
    let stream = stream::unfold(initial, |(mut upstream, mut translator, mut carry)| async move {
        loop {
            let chunk = match upstream.next().await {
                Some(Ok(chunk)) => chunk,
                Some(Err(err)) => {
                    let events = translator.finish();
                    if events.is_empty() {
                        let io = std::io::Error::other(err.to_string());
                        return Some((Err(io), (upstream, translator, carry)));
                    }
                    return Some((Ok(sse_bytes(events)), (upstream, translator, carry)));
                }
                None => {
                    let events = translator.finish();
                    return if events.is_empty() {
                        None
                    } else {
                        Some((Ok(sse_bytes(events)), (upstream, translator, carry)))
                    };
                }
            };
            carry.extend_from_slice(&chunk);
            if let Some(text) = take_utf8(&mut carry) {
                let events = translator.push(&text);
                if !events.is_empty() {
                    let payload = Ok::<Bytes, std::io::Error>(sse_bytes(events));
                    return Some((payload, (upstream, translator, carry)));
                }
            }
        }
    });
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    if let Ok(value) = HeaderValue::from_str(&label) { headers.insert("x-freeflow-model", value); }
    response
}

/// Split the leading valid UTF-8 prefix out of the buffer.
///
/// A chunk may end in the middle of a multi-byte character, so the remainder
/// stays in the buffer until the next chunk completes it.
fn take_utf8(buffer: &mut BytesMut) -> Option<String> {
    if buffer.is_empty() {
        return None;
    }
    let (valid, incomplete) = match std::str::from_utf8(buffer) {
        Ok(_) => (buffer.len(), false),
        Err(err) => (err.valid_up_to(), err.error_len().is_none()),
    };
    if valid == 0 {
        if incomplete {
            return None;
        }
        // The bytes are not UTF-8: keep them as replacement characters and
        // drop them from the buffer.
        let owned = String::from_utf8_lossy(buffer).into_owned();
        buffer.clear();
        return Some(owned);
    }
    let head = buffer.split_to(valid);
    Some(String::from_utf8_lossy(&head).into_owned())
}

/// Translates OpenAI chat-completion SSE into Anthropic message events.
///
/// Pure state machine: feed text chunks with [`SseTranslator::push`], drain the
/// closing events with [`SseTranslator::finish`]. Each returned string is one
/// complete `event: <name>\ndata: <json>\n\n` block.
struct SseTranslator {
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
    fn new(model: String) -> Self {
        Self {
            pending: String::new(), event_data: String::new(), started: false, stopped: false,
            output_tokens: 0, finish_reason: None, model,
            id: format!("msg_{}", Identity::session()),
        }
    }

    fn push(&mut self, chunk: &str) -> Vec<String> {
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

    fn finish(&mut self) -> Vec<String> {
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
