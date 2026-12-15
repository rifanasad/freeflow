//! Candidate resolution and the attempt ladder.
//!
//! One client request becomes an ordered list of `(provider, model)`
//! candidates. Each candidate gets `attempts_per_model` attempts, and each
//! attempt prefers a different egress proxy, so a rate-limited IP or model
//! never reaches the client.
//!
//! Two entry points share the same ladder: [`complete`] buffers a
//! non-streaming answer and goes through the completion cache, while [`stream`]
//! returns only after the first upstream chunk has arrived, which keeps a dead
//! proxy from committing a half-open `200` to the client.

mod body;
mod ladder;
mod wire;

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::StatusCode;
use bytes::Bytes;

use crate::app::App;
use crate::cache::CacheEntry;
use crate::error::{Error, Result};
use crate::model::ChatRequest;

use wire::Outcome;

/// Cache lead/follow rounds before giving up on the slot.
const CACHE_ROUNDS: usize = 3;

/// A finished non-streaming completion.
#[derive(Debug)]
pub struct Completed {
    /// Upstream status, `200` on success.
    pub status: StatusCode,
    /// Upstream content type.
    pub content_type: String,
    /// Response body.
    pub body: Bytes,
    /// Model that produced it, as `prefix/model`.
    pub label: String,
    /// Whether the body came from the cache.
    pub cached: bool,
}

/// A streaming completion whose first chunk has already arrived.
pub struct Streamed {
    /// Upstream status.
    pub status: StatusCode,
    /// Upstream content type.
    pub content_type: String,
    /// Body: the first chunk followed by the rest of the upstream stream.
    pub body: Body,
    /// Model that produced it, as `prefix/model`.
    pub label: String,
}

/// Run a non-streaming completion through the cache and the attempt ladder.
pub async fn complete(app: &App, request: &ChatRequest) -> Result<Completed> {
    let Some(key) = request.cache_key else {
        return ladder::run_buffered(app, request).await;
    };
    if !app.cache.enabled() {
        return ladder::run_buffered(app, request).await;
    }

    for _ in 0..CACHE_ROUNDS {
        if let Some(entry) = app.cache.get(key) {
            app.metrics.cache_hit();
            return Ok(Completed {
                status: body::status_of(entry.status),
                content_type: entry.content_type,
                body: Bytes::from(entry.body),
                label: entry.label,
                cached: true,
            });
        }
        let (flight, leader) = app.cache.begin(key).await;
        if !leader {
            app.metrics.coalesce();
            app.cache.abandon(flight);
            continue;
        }
        app.metrics.cache_miss();
        match ladder::run_buffered(app, request).await {
            Ok(done) => {
                app.cache.publish(
                    flight,
                    CacheEntry {
                        status: done.status.as_u16(),
                        content_type: done.content_type.clone(),
                        body: done.body.to_vec(),
                        stored: Instant::now(),
                        ttl: Duration::from_secs(1),
                        label: done.label.clone(),
                    },
                );
                app.metrics.cache_store();
                return Ok(done);
            }
            Err(err) => {
                app.cache.abandon(flight);
                return Err(err);
            }
        }
    }
    Err(Error::Exhausted("cache slot contention".to_string()))
}

/// Run a streaming completion and return once the first chunk is in hand.
pub async fn stream(app: &App, request: &ChatRequest) -> Result<Streamed> {
    match ladder::run(app, request).await? {
        Outcome::Stream {
            status,
            content_type,
            response,
            first,
            label,
            aliases,
        } => Ok(Streamed {
            status,
            content_type,
            body: body::tee(response, first, Arc::clone(&app.metrics), aliases),
            label,
        }),
        Outcome::Buffered(value) => Ok(Streamed {
            status: value.status,
            content_type: value.content_type,
            body: Body::from(value.body),
            label: value.label,
        }),
    }
}