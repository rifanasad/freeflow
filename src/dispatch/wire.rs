//! One upstream attempt: build the request, send it over the chosen egress,
//! and shape the answer into a buffered body or a committed stream.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use axum::http::{header, HeaderMap, StatusCode};
use bytes::Bytes;
use reqwest::{RequestBuilder, Response};
use tokio::time::timeout;

use super::body;
use crate::app::{read_limited, App};
use crate::config::{Config, ProviderConfig};
use crate::error::{Error, Result};
use crate::identity;
use crate::model::{Candidate, ChatRequest};
use crate::proxy::Lease;

/// The provider that gets the OpenCode identity lane.
const OPENCODE_PROVIDER: &str = "opencode";
/// The provider whose requests are compacted for the anonymous endpoint.
const POLLINATIONS_PROVIDER: &str = "pollinations";

/// A finished buffered attempt.
pub(crate) struct Buffered {
    pub(crate) status: StatusCode,
    pub(crate) content_type: String,
    pub(crate) body: Bytes,
    pub(crate) label: String,
}

/// The result of one successful attempt.
pub(crate) enum Outcome {
    Buffered(Buffered),
    Stream {
        status: StatusCode,
        content_type: String,
        response: Response,
        first: Bytes,
        label: String,
        aliases: BTreeMap<String, String>,
    },
}

/// Egress selected for one attempt.
pub(crate) enum Slot {
    Proxy(Lease),
    Direct,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn send(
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
    let opencode_lane = candidate.provider == OPENCODE_PROVIDER;
    let pollinations_lane = candidate.provider == POLLINATIONS_PROVIDER;
    let client = {
        let egress = app.egress.read().await;
        match &slot {
            Slot::Proxy(lease) => egress.client_for(Some(lease)).await?,
            Slot::Direct => egress.client_for(None).await?,
        }
    };

    // The OpenCode gate only answers the official CLI shape, so that lane's
    // body carries the preamble, the tool catalogue and the stream fields. The
    // Pollinations lane instead compacts the body to the anonymous budget.
    let base_body = request.upstream_body(candidate);
    let (body_value, aliases) = if opencode_lane {
        let injection = crate::opencode::inject(&base_body);
        (injection.body, injection.aliases)
    } else if pollinations_lane {
        (crate::pollinations::compact(&base_body, false), BTreeMap::new())
    } else {
        (base_body, BTreeMap::new())
    };

    // The identity lane rotates project and session per attempt and carries
    // the CLI's trace headers; other lanes send no identity headers.
    let identity_headers = if provider.identity {
        identity::attempt_headers()
    } else {
        HeaderMap::new()
    };

    let accept = if request.stream || opencode_lane {
        "text/event-stream"
    } else {
        body::DEFAULT_CONTENT_TYPE
    };
    let mut builder = client
        .post(provider.chat_url())
        .header(header::CONTENT_TYPE, body::DEFAULT_CONTENT_TYPE)
        .header(header::ACCEPT, accept)
        .headers(identity_headers)
        .json(&body_value);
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
        aliases,
        opencode_lane,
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

#[allow(clippy::too_many_arguments)]
async fn fetch(
    app: &App,
    config: &Config,
    streaming: bool,
    label: &str,
    builder: RequestBuilder,
    attempt_timeout: Duration,
    aliases: BTreeMap<String, String>,
    opencode_lane: bool,
) -> Result<Outcome> {
    // The OpenCode lane always streams upstream, even for a plain completion.
    let use_stream_send = streaming || opencode_lane;
    let mut response = if use_stream_send {
        // The total budget only covers headers and the first chunk; a long
        // server-sent-event stream must not inherit a 90 second ceiling.
        match timeout(attempt_timeout, builder.send()).await {
            Ok(result) => result.map_err(Error::from)?,
            Err(_) => return Err(Error::Timeout(attempt_timeout)),
        }
    } else {
        builder
            .timeout(attempt_timeout)
            .send()
            .await
            .map_err(Error::from)?
    };

    let status = response.status();
    let content_type = body::content_type_of(&response);

    if !status.is_success() {
        let code = status.as_u16();
        match code {
            429 => app.metrics.rate_limited(),
            500..=599 => app.metrics.server_error(),
            _ => app.metrics.upstream_error(),
        }
        let message = body::error_message(response).await;
        return Err(Error::Upstream {
            status: code,
            message,
        });
    }

    if use_stream_send {
        let first = timeout(attempt_timeout, response.chunk())
            .await
            .map_err(|_| Error::Timeout(attempt_timeout))?
            .map_err(Error::from)?;
        let first = match first {
            Some(chunk) if !chunk.is_empty() => chunk,
            _ => {
                return Err(Error::Transport(
                    "upstream closed the stream before the first chunk".to_string(),
                ))
            }
        };
        app.metrics.add_upstream_bytes(first.len() as u64);

        if opencode_lane && !streaming {
            // The gate answers SSE even for a plain completion: fold it into
            // one JSON object before the cache and the client see it.
            let raw =
                body::drain(response, first, config.server.max_response_bytes).await?;
            let value = crate::opencode::completion_from_sse(&raw, label, &aliases)?;
            let body = Bytes::from(serde_json::to_vec(&value).map_err(Error::Json)?);
            return Ok(Outcome::Buffered(Buffered {
                status,
                content_type: body::DEFAULT_CONTENT_TYPE.to_string(),
                body,
                label: label.to_string(),
            }));
        }

        return Ok(Outcome::Stream {
            status,
            content_type,
            response,
            first,
            label: label.to_string(),
            aliases,
        });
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