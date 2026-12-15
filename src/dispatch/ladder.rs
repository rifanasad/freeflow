//! The attempt ladder: walk the candidate models and the egress pool until one
//! of them answers, retrying dropped routes and rate-limited models along the
//! way.

use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::time::sleep;

use super::body;
use super::wire::{self, Outcome, Slot};
use super::Completed;
use crate::app::App;
use crate::config::Config;
use crate::error::{Error, Result};
use crate::model::ChatRequest;
use crate::proxy::Lease;

/// Token bucket key used for direct egress.
const DIRECT_KEY: &str = "direct";
/// Rounds spent waiting for an egress token before an attempt is declared lost.
const ACQUIRE_ROUNDS: usize = 3;
/// Candidates inspected per token probe before falling back to waiting.
const PICK_ROUNDS: usize = 4;
/// Transport retries per request before the ladder gives up.
const MAX_TRANSPORT_RETRIES: u32 = 24;
/// Cap on one drained upstream stream.
const DRAIN_LIMIT: usize = 32 * 1024 * 1024;

/// Run the ladder and always return a buffered body, draining an upstream
/// stream when a non-streaming request was answered with SSE anyway.
pub(super) async fn run_buffered(app: &App, request: &ChatRequest) -> Result<Completed> {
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
            aliases,
        } => {
            // Defensive: a non-streaming client received a stream. Drain it
            // and, when it is SSE, fold it into one completion object.
            let raw = body::drain(response, first, DRAIN_LIMIT).await?;
            let is_sse = content_type.contains("text/event-stream");
            let (body, content_type) = if is_sse {
                let value = crate::opencode::completion_from_sse(&raw, &label, &aliases)?;
                (
                    Bytes::from(serde_json::to_vec(&value).map_err(Error::Json)?),
                    "application/json".to_string(),
                )
            } else {
                (raw, content_type)
            };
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

/// Run the ladder.
pub(super) async fn run(app: &App, request: &ChatRequest) -> Result<Outcome> {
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
            match wire::send(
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