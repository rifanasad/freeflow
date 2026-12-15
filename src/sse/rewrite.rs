//! Live SSE stream rewriting.
//!
//! Splits a byte stream on newlines and rewrites each complete `data:` JSON
//! payload through a caller-supplied function, leaving every other line
//! untouched. Used by the OpenCode lane to map renamed tool names back to the
//! caller's on a stream that otherwise passes through byte for byte.

use bytes::{Bytes, BytesMut};
use futures_util::stream::{self, BoxStream, Stream, StreamExt};
use serde_json::Value;

/// Upper bound on buffered, unterminated SSE lines.
const MAX_LINE_BYTES: usize = 1024 * 1024;

/// Rewrite the `data:` JSON payloads of an SSE byte stream on the fly.
///
/// The stream is split on newlines; each complete `data:` line is parsed, handed
/// to `rewriter`, and re-serialized. Incomplete lines are held until the next
/// chunk completes them, and a line that never terminates is flushed at
/// [`MAX_LINE_BYTES`] rather than buffered without bound. Non-`data:` lines,
/// the `[DONE]` sentinel and malformed payloads pass through unchanged.
pub fn rewrite_stream<S, F>(
    source: S,
    rewriter: F,
) -> BoxStream<'static, Result<Bytes, std::io::Error>>
where
    S: Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static,
    F: Fn(&mut Value) + Send + 'static,
{
    Box::pin(stream::unfold(
        (source.boxed(), BytesMut::new(), rewriter),
        |(mut source, mut buffer, rewriter)| async move {
            loop {
                if let Some(end) = buffer.iter().position(|byte| *byte == b'\n') {
                    let line = buffer.split_to(end + 1);
                    let out = rewrite_line(&line, &rewriter);
                    return Some((Ok(out), (source, buffer, rewriter)));
                }
                // Bind before matching: the `next()` future borrows the source,
                // and the match arms below move it.
                let next = source.next().await;
                match next {
                    Some(Ok(chunk)) => {
                        if buffer.len().saturating_add(chunk.len()) > MAX_LINE_BYTES {
                            let out = rewrite_line(&buffer, &rewriter);
                            buffer.clear();
                            return Some((Ok(out), (source, buffer, rewriter)));
                        }
                        buffer.extend_from_slice(&chunk);
                    }
                    Some(Err(err)) => return Some((Err(err), (source, buffer, rewriter))),
                    None => {
                        if buffer.is_empty() {
                            return None;
                        }
                        let line = buffer.split_to(buffer.len());
                        let out = rewrite_line(&line, &rewriter);
                        return Some((Ok(out), (source, buffer, rewriter)));
                    }
                }
            }
        },
    ))
}

/// Rewrite the `data:` payload of one SSE line; anything else passes through.
fn rewrite_line<F: Fn(&mut Value)>(line: &[u8], rewriter: &F) -> Bytes {
    let Ok(text) = std::str::from_utf8(line) else {
        return Bytes::copy_from_slice(line);
    };
    let Some(rest) = text.strip_prefix("data:") else {
        return Bytes::copy_from_slice(line);
    };
    let payload = rest.strip_prefix(' ').unwrap_or(rest);
    let trimmed = payload.trim_end_matches(['\r', '\n']);
    if trimmed.is_empty() || trimmed == "[DONE]" {
        return Bytes::copy_from_slice(line);
    }
    let Ok(mut value) = serde_json::from_str::<Value>(trimmed) else {
        return Bytes::copy_from_slice(line);
    };
    rewriter(&mut value);
    let Ok(payload) = serde_json::to_vec(&value) else {
        return Bytes::copy_from_slice(line);
    };
    let mut out = Vec::with_capacity(payload.len() + 8);
    out.extend_from_slice(b"data: ");
    out.extend_from_slice(&payload);
    out.extend_from_slice(b"\n");
    Bytes::from(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn rewrite_stream_rewrites_data_lines_and_passes_the_rest() {
        let rewriter = |value: &mut Value| {
            if let Some(object) = value.as_object_mut() {
                object.insert("seen".to_string(), Value::Bool(true));
            }
        };
        let chunk = json!({"choices": [{"delta": {"content": "hi"}}]});
        let line = format!("data: {chunk}\n\n");
        let (head, tail) = line.split_at(10);
        let source = stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::copy_from_slice(head.as_bytes())),
            Ok(Bytes::copy_from_slice(tail.as_bytes())),
            Ok(Bytes::from_static(b"event: ping\n")),
            Ok(Bytes::from_static(b"data: [DONE]\n\n")),
        ]);
        let text: String = rewrite_stream(source, rewriter)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|item| item.expect("chunk"))
            .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
            .collect();
        assert!(text.contains("\"seen\":true"), "{text}");
        assert!(text.contains("event: ping\n"), "{text}");
        assert!(text.contains("data: [DONE]"), "{text}");
    }

    #[tokio::test]
    async fn rewrite_stream_passes_malformed_payloads_through() {
        let rewriter = |value: &mut Value| {
            if let Some(object) = value.as_object_mut() {
                object.insert("seen".to_string(), Value::Bool(true));
            }
        };
        let source =
            stream::iter(vec![Ok::<Bytes, std::io::Error>(Bytes::from_static(
                b"data: {not json\n",
            ))]);
        let text: String = rewrite_stream(source, rewriter)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|item| item.expect("chunk"))
            .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
            .collect();
        assert_eq!(text, "data: {not json\n");
    }
}