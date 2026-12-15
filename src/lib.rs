//! Freeflow: an OpenAI-compatible gateway for free model tiers.
//!
//! Free tiers are limited per account, per IP and per model. Freeflow treats
//! all three as variables it can move: a request is retried on a different
//! egress proxy when an upstream answers `429`, and it falls through to the
//! next candidate model when a whole egress cohort is exhausted.
//!
//! Layers, from the outside in:
//!
//! * [`api`] — axum router, OpenAI wire format, admin surface.
//! * [`anthropic`] — Anthropic Messages compatibility (`POST /v1/messages`).
//! * [`dispatch`] — candidate resolution, attempt ladder, streaming commit.
//! * [`pollinations`] — anonymous-lane payload compaction for the fallback.
//! * [`cache`] — TTL cache plus request coalescing (singleflight).
//! * [`catalog`] — provider model catalog with static bootstrap fallback.
//! * [`egress`] — pooled reqwest clients, one per proxy.
//! * [`probe`] — liveness probes that decide which proxy may be leased.
//! * [`proxy`] — free proxy discovery, scoring and rotation.
//! * [`ratelimit`] — per-egress token buckets that pre-empt `429`s.
//! * [`metrics`] — lock-free counters in Prometheus text format.

pub mod anthropic;
pub mod api;
pub mod app;
pub mod cache;
pub mod catalog;
pub mod config;
pub mod dispatch;
pub mod egress;
pub mod error;
pub mod identity;
pub mod metrics;
pub mod model;
pub mod opencode;
pub mod pollinations;
pub mod probe;
pub mod proxy;
pub mod ratelimit;
pub mod sse;

pub use config::Config;
pub use error::Error;
pub use error::Result;
