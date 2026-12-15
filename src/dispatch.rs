//! Candidate resolution and the attempt ladder.
//!
//! One client request becomes an ordered list of `(provider, model)`
//! candidates. Each candidate gets `attempts_per_model` attempts, and each
//! attempt prefers a different egress proxy, so a rate-limited IP or model
//! never reaches the client.
//!
//! Two entry points share the same ladder: [`complete`] buffers a
//! non-streaming answer and goes through the completion cache, while
//! [`stream`] returns only after the first upstream chunk has arrived, which
//! keeps a dead proxy from committing a half-open `200` to the client.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{header, HeaderMap, StatusCode};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use reqwest::{RequestBuilder, Response};
use tokio::time::{sleep, timeout};

use crate::app::{read_limited, App};
use crate::cache::CacheEntry;
use crate::config::{Config, ProviderConfig};
use crate::error::{Error, Result};
use crate::identity::Identity;
use crate::metrics::Metrics;
use crate::model::{ChatRequest, Candidate};
use crate::proxy::Lease;

/// Token bucket key used for direct egress.
const DIRECT_KEY: &str = "direct";
/// Error bodies are truncated to this many bytes.
const ERROR_BODY_LIMIT: usize = 2_048;
/// Rounds spent waiting for an egress token before an attempt is declared lost.
const ACQUIRE_ROUNDS: usize = 3;
/// Candidates inspected per token probe before falling back to waiting.
const PICK_ROUNDS: usize = 4;
/// Cache lead/follow rounds before giving up on the slot.
const CACHE_ROUNDS: usize = 3;
/// Transport retries per request before the ladder gives up.
const MAX_TRANSPORT_RETRIES: u32 = 24;
/// Default content type when an upstream omits one.
const DEFAULT_CONTENT_TYPE: &str = "application/json";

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

/// Borrowed pieces of one successful attempt.
struct Buffered {
    status: StatusCode,
    content_type: String,
    body: Bytes,
    label: String,
}

/// Internal result of one successful attempt.
enum Outcome {
    Buffered(Buffered),
    Stream {
        status: StatusCode,
        content_type: String,
        response: Response,
        first: Bytes,
        label: String,
    },
}

/// Egress selected for one attempt.
enum Slot {
    Proxy(Lease),
    Direct,
}

/// Run a non-streaming completion through the cache and the attempt ladder.
pub async fn complete(app: &App, request: &ChatRequest) -> Result<Completed> {
    let Some(key) = request.cache_key else {
        return run_buffered(app, request).await;
    };
    if !app.cache.enabled() {
        return run_buffered(app, request).await;
    }

    for _ in 0..CACHE_ROUNDS {
        if let Some(entry) = app.cache.get(key) {
            app.metrics.cache_hit();
            return Ok(Completed {
                status: status_of(entry.status),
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
        match run_buffered(app, request).await {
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
    match run(app, request).await? {
        Outcome::Stream {
            status,
            content_type,
            response,
            first,
            label,
        } => Ok(Streamed {
            status,
            content_type,
            body: tee(response, first, Arc::clone(&app.metrics)),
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

/// Run the ladder and always return a buffered body, draining an upstream
/// stream when a non-streaming request was answered with SSE anyway.
async fn run_buffered(app: &App, request: &ChatRequest) -> Result<Completed> {
    match run(app, request).await? {
        Outcome::Buffered(value) => Ok(Completed {
            status: value.status,
            content_type: value.content_type,
            body: value.body,
            label: value.label,
            cached: false,
        }),
        Outcome::Stream {
            status,
            content_type,
            response,
            first,
            label,
        } => {
            let body = drain(response, first, 32 * 1024 * 1024).await?;
            Ok(Completed {
                status,
                content_type,
                body,
                label,
                cached: false,
            })
        }
    }
}

async fn run(app: &App, request: &ChatRequest) -> Result<Outcome> {
    let config = app.config().await;
    let candidates = app.catalog.resolve(&request.model, &config)?;
    let budget = Duration::from_secs(config.server.request_timeout_secs.max(1));
    let deadline = Instant::now() + budget;
    let attempt_timeout = app.egress.read().await.attempt_timeout();
    let attempts = config.routing.attempts_per_model.max(1);
    let transport_window = Duration::from_secs(config.routing.transport_retry_secs);
    let mut last_error: Option<Error> = None;
    // A dropped route is an event, not a verdict: transport failures are
    // retried on the same candidate until this deadline closes.
    let mut transport_deadline: Option<Instant> = None;
    let mut transport_retries = 0u32;

    for (index, candidate) in candidates.iter().enumerate() {
        if index > 0 {
            app.metrics.model_switch();
        }
        let Some(provider) = config.providers.get(&candidate.provider) else {
            continue;
        };
        let mut direct_used = 0u32;
        let mut normal_attempts = 0u32;
        let mut transport_attempts = 0u32;
        loop {
            let spent = normal_attempts + transport_attempts;
            if spent > 0 {
                pause(&config, spent, deadline).await?;
            }
            let Some(slot) = acquire(app, &config, direct_used, deadline, budget).await? else {
                // No egress for this candidate: move on to the next model.
                break;
            };
            if matches!(&slot, Slot::Direct) {
                direct_used += 1;
            }
            match send(
                app,
                &config,
                provider,
                request,
                candidate,
                slot,
                attempt_timeout,
            )
            .await
            {
                Ok(value) => return Ok(value),
                Err(err) => {
                    let retryable = err.retryable();
                    let switchable = err.model_switchable();
                    if is_transport_failure(&err) {
                        transport_retries += 1;
                        transport_attempts += 1;
                        if transport_deadline.is_none() {
                            transport_deadline = Some(Instant::now() + transport_window);
                        }
                        let window_open = transport_window > Duration::ZERO
                            && transport_retries <= MAX_TRANSPORT_RETRIES
                            && Instant::now() < transport_deadline.unwrap_or_else(Instant::now)
                            && Instant::now() < deadline;
                        if window_open {
                            // The request never reached the upstream, so the
                            // egress carries no quota: retry the same model.
                            direct_used = 0;
                            continue;
                        }
                        last_error = Some(err);
                        break;
                    }
                    normal_attempts += 1;
                    if !retryable {
                        if switchable {
                            last_error = Some(err);
                            break;
                        }
                        return Err(err);
                    }
                    last_error = Some(err);
                    if normal_attempts >= attempts {
                        break;
                    }
                }
            }
        }
    }

    Err(last_error.unwrap_or_else(|| {
        Error::Exhausted(format!("no candidate for {:?}", request.model))
    }))
}

/// Whether the request never reached the upstream.
///
/// These failures say nothing about the model: the route was gone, the proxy
/// was dead or the connection timed out. The same candidate can still answer.
fn is_transport_failure(error: &Error) -> bool {
    matches!(error, Error::Transport(_) | Error::Timeout(_) | Error::Io(_))
}

async fn acquire(
    app: &App,
    config: &Config,
    direct_used: u32,
    deadline: Instant,
    budget: Duration,
) -> Result<Option<Slot>> {
    let direct_budget = config.routing.attempts_per_egress.max(1);
    let direct_ok = config.egress.direct && direct_used < direct_budget;
    for _ in 0..ACQUIRE_ROUNDS {
        if let Some(lease) = pick_proxy(app).await {
            return Ok(Some(Slot::Proxy(lease)));
        }
        if direct_ok && app.limiter.try_take(DIRECT_KEY) {
            return Ok(Some(Slot::Direct));
        }
        // Nothing can be leased right now. With verification on, waiting does
        // not help: an endpoint that never answered has to be probed first,
        // and direct egress is the path that works while that happens.
        if config.egress.require_verified && app.pool.verified_count().await == 0 {
            return Ok(None);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::Timeout(budget));
        }
        let wait = app.limiter.next_token(DIRECT_KEY);
        let wait = if wait.is_zero() {
            Duration::from_millis(40)
        } else {
            wait.min(Duration::from_millis(200))
        };
        sleep(wait.min(remaining)).await;
    }
    Ok(None)
}

async fn pick_proxy(app: &App) -> Option<Lease> {
    for _ in 0..PICK_ROUNDS {
        let lease = app.pool.pick().await?;
        if app.limiter.try_take(&lease.key()) {
            return Some(lease);
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn send(
    app: &App,
    config: &Config,
    provider: &ProviderConfig,
    request: &ChatRequest,
    candidate: &Candidate,
    slot: Slot,
    attempt_timeout: Duration,
) -> Result<Outcome> {
    let label = candidate.label();
    let direct = matches!(&slot, Slot::Direct);
    let client = {
        let egress = app.egress.read().await;
        match &slot {
            Slot::Proxy(lease) => egress.client_for(Some(lease)).await?,
            Slot::Direct => egress.client_for(None).await?,
        }
    };

    let mut identity_headers = HeaderMap::new();
    if provider.identity {
        app.identity
            .apply(&mut identity_headers, &Identity::session());
    }

    let accept = if request.stream {
        "text/event-stream"
    } else {
        DEFAULT_CONTENT_TYPE
    };
    let mut builder = client
        .post(provider.chat_url())
        .header(header::CONTENT_TYPE, DEFAULT_CONTENT_TYPE)
        .header(header::ACCEPT, accept)
        .headers(identity_headers)
        .json(&request.upstream_body(candidate));
    if let Some(key) = &provider.api_key {
        builder = builder.bearer_auth(key);
    }
    for (name, value) in &provider.headers {
        builder = builder.header(name.as_str(), value.as_str());
    }

    app.metrics.attempt();
    if direct {
        app.metrics.direct_attempt();
    } else {
        app.metrics.proxy_attempt();
    }
    let started = Instant::now();
    let result = fetch(
        app,
        config,
        request.stream,
        &label,
        builder,
        attempt_timeout,
    )
    .await;

    match &result {
        Ok(_) => {
            app.metrics.attempt_ok();
            if let Slot::Proxy(lease) = &slot {
                lease.success(started.elapsed());
            }
        }
        Err(err) if err.retryable() => {
            let transport = matches!(err, Error::Transport(_) | Error::Timeout(_));
            if transport {
                app.metrics.upstream_error();
            }
            if let Slot::Proxy(lease) = &slot {
                if transport {
                    // The endpoint never answered: park it at once and drop
                    // its verified flag, so a dead address is never leased
                    // again before it passes a fresh probe.
                    lease.transport_failure(config.egress.cooldown_secs);
                    app.metrics.proxy_transport_error();
                } else if matches!(err, Error::Upstream { status: 429, .. }) {
                    lease.hard_failure(config.egress.cooldown_secs);
                } else {
                    lease.failure();
                }
                app.metrics.rotation();
            }
        }
        Err(_) => {
            if let Slot::Proxy(lease) = &slot {
                lease.success(started.elapsed());
            }
        }
    }
    result
}

async fn fetch(
    app: &App,
    config: &Config,
    streaming: bool,
    label: &str,
    builder: RequestBuilder,
    attempt_timeout: Duration,
) -> Result<Outcome> {
    let mut response = if streaming {
        // The total budget only covers headers and the first chunk; a long
        // server-sent-event stream must not inherit a 90 second ceiling.
        match timeout(attempt_timeout, builder.send()).await {
            Ok(result) => result.map_err(Error::from)?,
            Err(_) => return Err(Error::Timeout(attempt_timeout)),
        }
    } else {
        builder.timeout(attempt_timeout).send().await.map_err(Error::from)?
    };

    let status = response.status();
    let content_type = content_type_of(&response);

    if !status.is_success() {
        let code = status.as_u16();
        match code {
            429 => app.metrics.rate_limited(),
            500..=599 => app.metrics.server_error(),
            _ => app.metrics.upstream_error(),
        }
        let message = error_message(response).await;
        return Err(Error::Upstream {
            status: code,
            message,
        });
    }

    if streaming {
        let first = timeout(attempt_timeout, response.chunk())
            .await
            .map_err(|_| Error::Timeout(attempt_timeout))?
            .map_err(Error::from)?;
        return match first {
            Some(chunk) if !chunk.is_empty() => {
                app.metrics.add_upstream_bytes(chunk.len() as u64);
                Ok(Outcome::Stream {
                    status,
                    content_type,
                    response,
                    first: chunk,
                    label: label.to_string(),
                })
            }
            _ => Err(Error::Transport(
                "upstream closed the stream before the first chunk".to_string(),
            )),
        };
    }

    let body = read_limited(response, config.server.max_response_bytes).await?;
    app.metrics.add_upstream_bytes(body.len() as u64);
    Ok(Outcome::Buffered(Buffered {
        status,
        content_type,
        body,
        label: label.to_string(),
    }))
}

fn tee(response: Response, first: Bytes, metrics: Arc<Metrics>) -> Body {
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
    Body::from_stream(head.chain(tail))
}

async fn drain(mut response: Response, first: Bytes, limit: usize) -> Result<Bytes> {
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

async fn error_message(response: Response) -> String {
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

fn content_type_of(response: &Response) -> String {
    response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
        .unwrap_or_else(|| DEFAULT_CONTENT_TYPE.to_string())
}

fn status_of(status: u16) -> StatusCode {
    StatusCode::from_u16(status).unwrap_or(StatusCode::OK)
}

async fn pause(config: &Config, attempt: u32, deadline: Instant) -> Result<()> {
    let base = config.routing.backoff_ms.max(1);
    let cap = config.routing.max_backoff_ms.max(base);
    let factor = 1u64 << attempt.min(6);
    let delay = Duration::from_millis(base.saturating_mul(factor).min(cap));
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(Error::Timeout(Duration::from_secs(
            config.server.request_timeout_secs.max(1),
        )));
    }
    sleep(delay.min(remaining)).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    /// A pool entry that never passed a probe must not be leased, and the
    /// request has to go out directly instead of stalling behind dead proxies.
    #[tokio::test]
    async fn acquire_falls_back_to_direct_when_no_proxy_is_verified() {
        let mut config = Config::default();
        config.egress.direct = true;
        config.egress.require_verified = true;
        config.egress.sources.clear();
        config.routing.attempts_per_egress = 1;
        config.validate().expect("config");

        let app = App::new(config, PathBuf::from("dispatch-test.toml"))
            .await
            .expect("app");
        app.pool.ingest("1.2.3.4:8080", "test").await;
        assert_eq!(app.pool.available().await, 0, "unverified proxy is leasable");

        let live = app.config().await;
        let budget = Duration::from_secs(5);
        let deadline = Instant::now() + budget;
        let slot = acquire(&app, &live, 0, deadline, budget)
            .await
            .expect("slot");
        assert!(
            matches!(slot, Some(Slot::Direct)),
            "an unverified proxy was leased"
        );
    }

    /// A connect failure is not a model failure, so it stays retryable.
    #[test]
    fn transport_failures_are_told_apart_from_upstream_answers() {
        assert!(is_transport_failure(&Error::Transport("connect".into())));
        assert!(is_transport_failure(&Error::Timeout(Duration::from_secs(1))));
        assert!(is_transport_failure(&Error::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "refused"
        ))));
        assert!(!is_transport_failure(&Error::Upstream {
            status: 429,
            message: "slow down".into()
        }));
        assert!(!is_transport_failure(&Error::BadRequest("bad".into())));
    }
}
