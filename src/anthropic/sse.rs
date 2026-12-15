//! Streaming half of the Anthropic compatibility layer: the OpenAI
//! chat-completions SSE stream is translated into Anthropic message events
//! ([`translator`]) and wrapped in the response body.

mod translator;

use axum::body::{Body, Bytes};
use axum::http::{header, HeaderValue};
use axum::response::Response;
use bytes::BytesMut;
use futures_util::stream::{self, StreamExt};

use crate::dispatch;

use translator::SseTranslator;

pub(super) fn build_stream_response(streamed: dispatch::Streamed) -> Response {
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

fn sse_bytes(events: Vec<String>) -> Bytes {
    Bytes::from(events.concat())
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
