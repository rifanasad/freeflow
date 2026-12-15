//! Streaming body helpers: the client tee, the bounded drain, and the small
//! response accessors shared by the wire and ladder layers.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, StatusCode};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use reqwest::Response;
use serde_json::Value;

use crate::app::read_limited;
use crate::error::{Error, Result};
use crate::metrics::Metrics;

/// Error bodies are truncated to this many bytes.
pub(crate) const ERROR_BODY_LIMIT: usize = 2_048;
/// Default content type when an upstream omits one.
pub(crate) const DEFAULT_CONTENT_TYPE: &str = "application/json";

/// Tee a committed upstream stream into the client body, counting bytes.
///
/// When `aliases` is non-empty the OpenCode lane renamed caller tools on the
/// way out, so every `data:` payload is passed back through the rename map on
/// the way in. With no aliases the stream passes through byte for byte.
pub(crate) fn tee(
    response: Response,
    first: Bytes,
    metrics: Arc<Metrics>,
    aliases: BTreeMap<String, String>,
) -> Body {
    let head_metrics = Arc::clone(&metrics);
    let head = futures_util::stream::once(async move {
        head_metrics.add_upstream_bytes(first.len() as u64);
        head_metrics.add_client_bytes(first.len() as u64);
        Ok::<Bytes, std::io::Error>(first)
    });
    let tail = response.bytes_stream().map(move |item| {
        item.inspect(|chunk| {
            metrics.add_upstream_bytes(chunk.len() as u64);
            metrics.add_client_bytes(chunk.len() as u64);
        })
        .map_err(std::io::Error::other)
    });
    let combined = head.chain(tail);
    let body_stream: futures_util::stream::BoxStream<
        'static,
        std::result::Result<Bytes, std::io::Error>,
    > = if aliases.is_empty() {
        Box::pin(combined)
    } else {
        let rewriter = move |value: &mut Value| {
            crate::opencode::rewrite_tool_names(value, &aliases);
        };
        crate::sse::rewrite_stream(combined, rewriter)
    };
    Body::from_stream(body_stream)
}

/// Drain the rest of a committed stream, bounded by `limit`.
pub(crate) async fn drain(mut response: Response, first: Bytes, limit: usize) -> Result<Bytes> {
    let mut buffer = BytesMut::with_capacity(first.len());
    buffer.extend_from_slice(&first);
    while let Some(chunk) = response.chunk().await? {
        if buffer.len() + chunk.len() > limit {
            return Err(Error::Upstream {
                status: 502,
                message: format!("upstream body exceeds {limit} bytes"),
            });
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(buffer.freeze())
}

/// Read a bounded error body, or the status text when it is empty.
pub(crate) async fn error_message(response: Response) -> String {
    let status = response.status();
    match read_limited(response, ERROR_BODY_LIMIT).await {
        Ok(bytes) if !bytes.is_empty() => {
            let text = String::from_utf8_lossy(&bytes).trim().to_string();
            if text.is_empty() {
                status.to_string()
            } else {
                text
            }
        }
        _ => status.to_string(),
    }
}

/// The response content type, with a JSON default.
pub(crate) fn content_type_of(response: &Response) -> String {
    response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
        .unwrap_or_else(|| DEFAULT_CONTENT_TYPE.to_string())
}

/// Parse a status code, defaulting to OK.
pub(crate) fn status_of(status: u16) -> StatusCode {
    StatusCode::from_u16(status).unwrap_or(StatusCode::OK)
}