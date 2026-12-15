//! Proxy liveness verification.
//!
//! A proxy list says where an endpoint might be, not that it carries traffic.
//! Free lists are mostly stale, so the scheduler may only lease an endpoint
//! that answered a real request recently. This module proves liveness with a
//! cheap HTTP probe and records the result in the pool.

use std::time::{Duration, Instant};

use futures_util::stream::{self, StreamExt};
use serde::Serialize;

use crate::app::App;
use crate::proxy::ProxySpec;

/// Outcome of one verification cycle.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct ProbeReport {
    /// Proxies probed in this cycle.
    pub probed: usize,
    /// Proxies that answered.
    pub verified: usize,
    /// Proxies that failed the probe.
    pub failed: usize,
}

/// Whether an HTTP status proves the tunnel carries traffic.
///
/// `401`, `403` and `429` are answers from the origin behind a working
/// tunnel; every other status means the endpoint answered something else.
pub fn status_is_alive(status: u16) -> bool {
    matches!(status, 200..=299 | 401 | 403 | 429)
}

/// Result of one proxy probe.
enum ProbeOutcome {
    Alive {
        key: String,
        latency_ms: u64,
    },
    Dead {
        key: String,
    },
}

/// Probe one batch of proxies and update the pool.
///
/// A broken proxy never fails the cycle: it is parked and the sweep moves on.
pub async fn verify_cycle(app: &App) -> ProbeReport {
    let config = app.config().await;
    let targets = config.egress.probe_targets();
    if targets.is_empty() {
        return ProbeReport::default();
    }
    let batch = config.egress.probe_batch.max(1);
    let concurrency = config.egress.probe_concurrency.max(1);
    let budget = Duration::from_secs(config.egress.probe_timeout_secs.max(1));
    let cooldown = config.egress.cooldown_secs;
    let max_failures = config.egress.probe_max_failures.max(1);
    let stale_secs = config.egress.probe_stale_secs;

    let candidates = app.pool.candidates_for_verification(batch, stale_secs).await;
    let probed = candidates.len();
    if probed == 0 {
        return ProbeReport::default();
    }
    // A phone loses its route for seconds at a time. When the direct client
    // cannot reach any probe target either, the network is down, not the
    // proxies: parking them now would throw away a working pool over a blip.
    if !direct_reachable(app, &targets, budget).await {
        tracing::warn!("proxy verification skipped: the local network is down");
        return ProbeReport::default();
    }
    let outcomes = stream::iter(candidates)
        .map(move |spec| {
            let targets = targets.clone();
            async move { probe_one(app, spec, &targets, budget).await }
        })
        .buffer_unordered(concurrency)
        .collect::<Vec<_>>()
        .await;

    let mut verified = 0;
    let mut failed = 0;
    for outcome in outcomes {
        match outcome {
            ProbeOutcome::Alive { key, latency_ms } => {
                app.pool.mark_verified(&key, latency_ms).await;
                app.metrics.proxy_probe_ok();
                verified += 1;
            }
            ProbeOutcome::Dead { key } => {
                app.pool
                    .mark_probe_failed(&key, cooldown, max_failures)
                    .await;
                app.metrics.proxy_probe_fail();
                failed += 1;
            }
        }
    }
    ProbeReport {
        probed,
        verified,
        failed,
    }
}

/// Whether the local network can reach any probe target at all.
async fn direct_reachable(app: &App, targets: &[String], budget: Duration) -> bool {
    let client = app.egress.read().await.direct();
    for target in targets {
        match client.head(target).timeout(budget).send().await {
            Ok(response) if status_is_alive(response.status().as_u16()) => return true,
            Ok(_) => continue,
            Err(_) => continue,
        }
    }
    false
}

/// Probe one proxy endpoint once.
///
/// The probe is a `HEAD` request: the tunnel is proven without pulling the
/// body of a model listing down the phone's mobile data.
async fn probe_one(
    app: &App,
    spec: ProxySpec,
    targets: &[String],
    budget: Duration,
) -> ProbeOutcome {
    let key = spec.key();
    let Some(proxy_url) = spec.to_url() else {
        return ProbeOutcome::Dead { key };
    };
    let client = match app.egress.read().await.client_for_url(&key, &proxy_url).await {
        Ok(client) => client,
        Err(_) => return ProbeOutcome::Dead { key },
    };
    let started = Instant::now();
    for target in targets {
        match client.head(target).timeout(budget).send().await {
            Ok(response) if status_is_alive(response.status().as_u16()) => {
                return ProbeOutcome::Alive {
                    key,
                    latency_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                }
            }
            Ok(_) => continue,
            Err(_) => continue,
        }
        // A target that burned the whole budget means the tunnel is dead,
        // not that this one origin is unreachable. Trying the next target
        // would only multiply the sweep time.
        if started.elapsed() >= budget {
            break;
        }
    }
    ProbeOutcome::Dead { key }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origin_answers_prove_a_working_tunnel() {
        for status in [200, 204, 401, 403, 429] {
            assert!(status_is_alive(status), "{status}");
        }
    }

    #[test]
    fn other_statuses_prove_a_dead_tunnel() {
        for status in [301, 404, 407, 500, 502, 503] {
            assert!(!status_is_alive(status), "{status}");
        }
    }
}
