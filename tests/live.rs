//! Live end-to-end tests against the real free upstreams (opencode zen and
//! kilo gateway). No mocks: the gateway under test talks to the actual
//! internet, exactly like production.
//!
//! These tests are `#[ignore]`d so the offline `cargo test` pass skips them.
//! The CI `e2e` job runs them for real:
//!
//! ```text
//! FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored --nocapture
//! ```

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::http::{header, StatusCode};
use freeflow::api;
use freeflow::app::App;
use freeflow::config::Config;
use serde_json::{json, Value};
use tokio::net::TcpListener;

fn require_live() {
    assert!(
        std::env::var("FREEFLOW_LIVE_TESTS").as_deref() == Ok("1"),
        "live tests need FREEFLOW_LIVE_TESTS=1 and network access"
    );
}

/// Start a real gateway on an ephemeral port with direct egress (no proxy
/// lists, so the test is deterministic about its network path) and refresh
/// the catalog from the live model endpoints.
async fn start_gateway() -> (String, Arc<App>) {
    start_gateway_with("").await
}

async fn start_gateway_with(admin_token: &str) -> (String, Arc<App>) {
    require_live();
    let mut config = Config::default();
    config.server.bind = "127.0.0.1:0".to_string();
    config.server.admin_token = admin_token.to_string();
    config.server.request_timeout_secs = 240;
    config.egress.direct = true;
    config.egress.sources.clear();
    config.egress.refresh_secs = 0;
    config.routing.rpm_per_egress = 30;
    config.routing.attempts_per_model = 2;
    config.routing.backoff_ms = 200;
    config.routing.max_backoff_ms = 2_000;
    config.validate().expect("config");

    let app = App::new(config, PathBuf::from("live.toml"))
        .await
        .expect("app");
    let report = app.refresh_all().await;
    eprintln!("live catalog refresh: {report:?}");

    let router = api::router(Arc::clone(&app)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("serve");
    });
    (format!("http://{addr}"), app)
}

/// A gateway with only the OpenCode provider: no other lane can answer, so
/// every success or failure is attributable to the Zen free tier.
async fn start_gateway_opencode_only() -> (String, Arc<App>) {
    require_live();
    let mut config = Config::default();
    config.providers.remove("kilo");
    config.server.bind = "127.0.0.1:0".to_string();
    config.server.request_timeout_secs = 240;
    config.egress.direct = true;
    config.egress.sources.clear();
    config.egress.refresh_secs = 0;
    config.routing.rpm_per_egress = 30;
    config.routing.attempts_per_model = 2;
    config.routing.backoff_ms = 200;
    config.routing.max_backoff_ms = 2_000;
    config.validate().expect("config");

    let app = App::new(config, PathBuf::from("live.toml"))
        .await
        .expect("app");
    let report = app.refresh_all().await;
    eprintln!("live catalog refresh (opencode only): {report:?}");

    let router = api::router(Arc::clone(&app)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("serve");
    });
    (format!("http://{addr}"), app)
}

/// A gateway with only the Pollinations provider, so a success can only come
/// from the anonymous lane and its compaction.
async fn start_gateway_pollinations_only() -> (String, Arc<App>) {
    require_live();
    let mut config = Config::default();
    config.providers.remove("opencode");
    config.providers.remove("kilo");
    config.server.bind = "127.0.0.1:0".to_string();
    config.server.request_timeout_secs = 240;
    config.egress.direct = true;
    config.egress.sources.clear();
    config.egress.refresh_secs = 0;
    config.routing.rpm_per_egress = 30;
    config.routing.attempts_per_model = 2;
    config.routing.backoff_ms = 200;
    config.routing.max_backoff_ms = 2_000;
    config.validate().expect("config");

    let app = App::new(config, PathBuf::from("live.toml"))
        .await
        .expect("app");
    let report = app.refresh_all().await;
    eprintln!("live catalog refresh (pollinations only): {report:?}");

    let router = api::router(Arc::clone(&app)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("serve");
    });
    (format!("http://{addr}"), app)
}

/// The Pollinations anonymous fallback must answer on its own.
///
/// The gateway runs with only the Pollinations provider, so the answer can only
/// come from the anonymous lane, with the body compacted to its budget on the
/// way out.
#[tokio::test]
#[ignore = "live upstreams; run with FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored"]
async fn live_pollinations_fallback_answers() {
    let (base, _app) = start_gateway_pollinations_only().await;
    let response = client()
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "poll/openai-fast",
            "messages": [{"role": "user", "content": "Reply with exactly: ok"}],
            "max_tokens": 256
        }))
        .send()
        .await
        .expect("send");
    let status = response.status();
    let label = response
        .headers()
        .get("x-freeflow-model")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let text = response.text().await.expect("text");
    assert_eq!(status, StatusCode::OK, "pollinations lane body: {text}");
    let body: Value = serde_json::from_str(&text).expect("json body");
    let message = &body["choices"][0]["message"];
    assert!(
        message_has_output(message),
        "empty pollinations completion: {body}"
    );
    assert!(
        label.starts_with("poll/"),
        "expected the Pollinations lane, got {label:?}"
    );
    eprintln!(
        "live pollinations completion via {label}: content={:?}",
        message["content"].as_str().unwrap_or("")
    );
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(300))
        .build()
        .expect("client")
}

/// Whether a live answer carries any model output.
///
/// Free reasoning models answer with `content`, with `reasoning`, or with
/// `reasoning_details` only, and they can spend the whole token budget before
/// the visible text appears. Any of those proves the upstream really ran.
fn message_has_output(message: &Value) -> bool {
    let content = message["content"].as_str().unwrap_or("");
    let reasoning = message["reasoning"].as_str().unwrap_or("");
    if !content.trim().is_empty() || !reasoning.trim().is_empty() {
        return true;
    }
    message["reasoning_details"]
        .as_array()
        .map(|items| !items.is_empty())
        .unwrap_or(false)
}

#[tokio::test]
#[ignore = "live upstreams; run with FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored"]
async fn live_models_lists_real_free_models() {
    let (base, app) = start_gateway().await;
    let response = client()
        .get(format!("{base}/v1/models"))
        .send()
        .await
        .expect("send");
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await.expect("json");
    let data = body["data"].as_array().expect("data array");
    assert!(
        data.iter().any(|model| model["id"] == json!("auto")),
        "auto model missing: {data:?}"
    );
    let provider_models = data
        .iter()
        .filter(|model| {
            model["id"]
                .as_str()
                .map(|id| id.starts_with("oc/") || id.starts_with("kilo/"))
                .unwrap_or(false)
        })
        .count();
    assert!(
        provider_models >= 1,
        "no live provider models after refresh: {data:?}"
    );
    assert!(!app.catalog.is_empty());

    let one = client()
        .get(format!("{base}/v1/models/auto"))
        .send()
        .await
        .expect("send");
    assert_eq!(one.status(), StatusCode::OK);
    let missing = client()
        .get(format!("{base}/v1/models/definitely/not-a-model"))
        .send()
        .await
        .expect("send");
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
#[ignore = "live upstreams; run with FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored"]
async fn live_chat_completion_returns_a_real_answer() {
    let (base, app) = start_gateway().await;
    let response = client()
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "auto",
            "messages": [{"role": "user", "content": "Reply with exactly: ok"}],
            "max_tokens": 256,
            "temperature": 0.0
        }))
        .send()
        .await
        .expect("send");
    let status = response.status();
    let label = response
        .headers()
        .get("x-freeflow-model")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let text = response.text().await.expect("text");
    assert_eq!(status, StatusCode::OK, "model={label} body: {text}");
    let body: Value = serde_json::from_str(&text).expect("json body");
    let message = &body["choices"][0]["message"];
    assert!(message_has_output(message), "empty completion: {body}");
    eprintln!(
        "live completion via {label}: content={:?} reasoning={:?}",
        message["content"].as_str().unwrap_or(""),
        message["reasoning"].as_str().unwrap_or("")
    );
    let snapshot = app.metrics.snapshot();
    assert!(snapshot.upstream_ok >= 1, "{snapshot:?}");
}

/// The OpenCode free lane must answer on its own.
///
/// The gateway runs with the Kilo provider removed, so no other lane can
/// answer: a success can only come from Zen, and a failure carries the last
/// upstream error in the body. Fallback across the curated free models stays
/// on — that fall-through is the unlimited-access behaviour under test.
#[tokio::test]
#[ignore = "live upstreams; run with FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored"]
async fn live_opencode_zen_answers_an_opencode_model() {
    let (base, app) = start_gateway_opencode_only().await;
    let response = client()
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "oc/deepseek-v4.1-flash-free",
            "messages": [{"role": "user", "content": "Reply with exactly: ok"}],
            "max_tokens": 256,
            "temperature": 0.0
        }))
        .send()
        .await
        .expect("send");
    let status = response.status();
    let label = response
        .headers()
        .get("x-freeflow-model")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let text = response.text().await.expect("text");
    assert_eq!(status, StatusCode::OK, "zen lane body: {text}");
    let body: Value = serde_json::from_str(&text).expect("json body");
    let message = &body["choices"][0]["message"];
    assert!(message_has_output(message), "empty zen completion: {body}");
    assert!(
        label.starts_with("oc/"),
        "expected the Zen lane, got {label:?}"
    );
    eprintln!(
        "live zen completion via {label}: content={:?} reasoning={:?}",
        message["content"].as_str().unwrap_or(""),
        message["reasoning"].as_str().unwrap_or("")
    );
    let snapshot = app.metrics.snapshot();
    assert!(snapshot.upstream_ok >= 1, "{snapshot:?}");
}

#[tokio::test]
#[ignore = "live upstreams; run with FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored"]
async fn live_unknown_model_falls_back_to_a_real_upstream() {
    let (base, app) = start_gateway().await;
    let response = client()
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "freeflow-model-that-does-not-exist",
            "messages": [{"role": "user", "content": "Say hi in one word."}],
            "max_tokens": 256,
            "temperature": 0.0
        }))
        .send()
        .await
        .expect("send");
    let status = response.status();
    let label = response
        .headers()
        .get("x-freeflow-model")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let text = response.text().await.expect("text");
    assert_eq!(
        status,
        StatusCode::OK,
        "fallback to a live upstream failed: {text}"
    );
    assert!(!label.is_empty(), "no model label on the fallback answer: {text}");
    assert!(
        label.contains('/'),
        "fallback label is not a catalog candidate: {label}"
    );
    let body: Value = serde_json::from_str(&text).expect("json body");
    let message = &body["choices"][0]["message"];
    // The point of this test is the routing, not the prose: the live candidate
    // may answer with reasoning details only.
    assert!(
        body["choices"][0]["finish_reason"].is_string(),
        "no OpenAI completion envelope: {body}"
    );
    assert!(!message.is_null(), "no message in the fallback answer: {body}");
    eprintln!(
        "live fallback answered by {label}: content={:?} reasoning={:?}",
        message["content"].as_str().unwrap_or(""),
        message["reasoning"].as_str().unwrap_or("")
    );
    let snapshot = app.metrics.snapshot();
    assert!(snapshot.upstream_ok >= 1, "{snapshot:?}");
}

#[tokio::test]
#[ignore = "live upstreams; run with FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored"]
async fn live_stream_commits_after_first_chunk() {
    let (base, _app) = start_gateway().await;
    let response = client()
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "auto",
            "stream": true,
            "messages": [{"role": "user", "content": "Say hi in one word."}],
            "max_tokens": 8
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    assert!(
        content_type.starts_with("text/event-stream"),
        "content-type: {content_type}"
    );
    let text = response.text().await.expect("text");
    assert!(text.contains("data:"), "not SSE: {text}");
    eprintln!("live stream body ({} bytes): {:.200}", text.len(), text);
}

#[tokio::test]
#[ignore = "live upstreams; run with FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored"]
async fn live_admin_surface_and_metrics() {
    let (base, _app) = start_gateway_with("live-token").await;

    let denied = client()
        .get(format!("{base}/admin/stats"))
        .send()
        .await
        .expect("send");
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED, "admin without token");

    let stats = client()
        .get(format!("{base}/admin/stats"))
        .header(header::AUTHORIZATION, "Bearer live-token")
        .send()
        .await
        .expect("send");
    assert_eq!(stats.status(), StatusCode::OK, "admin with token");
    let stats: Value = stats.json().await.expect("json");
    assert!(stats["metrics"]["requests_total"].is_u64(), "{stats}");

    let metrics = client()
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("send");
    assert_eq!(metrics.status(), StatusCode::OK);
    let text = metrics.text().await.expect("text");
    assert!(text.contains("freeflow_requests_total"), "{text}");
    assert!(text.contains("freeflow_pool_proxies"), "{text}");

    let proxies = client()
        .get(format!("{base}/admin/proxies"))
        .header(header::AUTHORIZATION, "Bearer live-token")
        .send()
        .await
        .expect("send");
    assert_eq!(proxies.status(), StatusCode::OK);
    let body: Value = proxies.json().await.expect("json");
    assert_eq!(body["count"], json!(0));
}

/// A free proxy list is mostly dead, so the gateway must not depend on it.
///
/// The pool is filled with the real remote lists and verification is on; the
/// request still has to be answered, through a verified proxy or through the
/// direct fallback.
#[tokio::test]
#[ignore = "live upstreams; run with FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored"]
async fn live_completion_survives_a_dead_proxy_pool() {
    require_live();
    let mut config = Config::default();
    config.server.bind = "127.0.0.1:0".to_string();
    config.server.request_timeout_secs = 240;
    config.egress.direct = true;
    config.egress.require_verified = true;
    config.egress.refresh_secs = 0;
    config.egress.probe_interval_secs = 0;
    config.routing.rpm_per_egress = 30;
    config.routing.attempts_per_model = 2;
    config.routing.backoff_ms = 200;
    config.routing.max_backoff_ms = 2_000;
    config.validate().expect("config");

    let app = App::new(config, PathBuf::from("live.toml"))
        .await
        .expect("app");
    let report = app.refresh_all().await;
    eprintln!(
        "live proxy refresh: proxies={} sources_ok={} sources_failed={} verified={}",
        report.proxies, report.sources_ok, report.sources_failed, report.verified_proxies
    );

    let router = api::router(Arc::clone(&app)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("serve");
    });

    let response = client()
        .post(format!("http://{addr}/v1/chat/completions"))
        .json(&json!({
            "model": "auto",
            "messages": [{"role": "user", "content": "Say hi in one word."}],
            "max_tokens": 256,
            "temperature": 0.0
        }))
        .send()
        .await
        .expect("send");
    let status = response.status();
    let label = response
        .headers()
        .get("x-freeflow-model")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let text = response.text().await.expect("text");
    assert_eq!(
        status,
        StatusCode::OK,
        "completion through a dead proxy pool failed (model={label}): {text}"
    );
    let body: Value = serde_json::from_str(&text).expect("json body");
    assert!(
        body["choices"][0]["message"].is_object(),
        "no OpenAI completion envelope: {body}"
    );
    let snapshot = app.metrics.snapshot();
    assert!(
        snapshot.proxy_attempts + snapshot.direct_attempts > 0,
        "no egress was used: {snapshot:?}"
    );
    eprintln!(
        "live completion through the dead pool answered by {label}: \
         proxy_attempts={} direct_attempts={} verified={}",
        snapshot.proxy_attempts,
        snapshot.direct_attempts,
        app.pool.verified_count().await
    );
}

/// The Anthropic Messages surface must answer with a real upstream run.
#[tokio::test]
#[ignore = "live upstreams; run with FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored"]
async fn live_anthropic_messages_returns_a_real_answer() {
    let (base, _app) = start_gateway().await;
    let response = client()
        .post(format!("{base}/v1/messages"))
        .json(&json!({
            "model": "auto",
            "max_tokens": 256,
            "messages": [{"role": "user", "content": "Reply with exactly: ok"}],
        }))
        .send()
        .await
        .expect("send");
    let status = response.status();
    let text = response.text().await.expect("text");
    assert_eq!(status, StatusCode::OK, "anthropic body: {text}");
    let body: Value = serde_json::from_str(&text).expect("json body");
    assert_eq!(body["type"], json!("message"), "{body}");
    assert_eq!(body["role"], json!("assistant"), "{body}");
    assert!(
        body["id"].as_str().unwrap_or("").starts_with("msg_"),
        "{body}"
    );
    let answer = body["content"]
        .as_array()
        .expect("content array")
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect::<String>();
    assert!(!answer.trim().is_empty(), "empty anthropic answer: {body}");
    eprintln!("live anthropic answer: {answer:?}");
}

/// The streaming surface must emit Anthropic events, not OpenAI chunks.
#[tokio::test]
#[ignore = "live upstreams; run with FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored"]
async fn live_anthropic_messages_streams_anthropic_events() {
    let (base, _app) = start_gateway().await;
    let response = client()
        .post(format!("{base}/v1/messages"))
        .json(&json!({
            "model": "auto",
            "max_tokens": 128,
            "stream": true,
            "messages": [{"role": "user", "content": "Say hi in one word."}],
        }))
        .send()
        .await
        .expect("send");
    let status = response.status();
    let text = response.text().await.expect("text");
    assert_eq!(status, StatusCode::OK, "anthropic stream: {text}");
    assert!(text.contains("event: message_start"), "{text}");
    assert!(
        text.contains("event: content_block_delta") || text.contains("event: message_stop"),
        "{text}"
    );
    assert!(!text.contains("\"choices\""), "openai chunk leaked: {text}");
}

/// A request the gateway cannot route answers with the Anthropic envelope.
#[tokio::test]
#[ignore = "live upstreams; run with FREEFLOW_LIVE_TESTS=1 cargo test --test live -- --ignored"]
async fn live_anthropic_rejects_an_image_block() {
    let (base, _app) = start_gateway().await;
    let response = client()
        .post(format!("{base}/v1/messages"))
        .json(&json!({
            "model": "auto",
            "max_tokens": 64,
            "messages": [{
                "role": "user",
                "content": [{"type": "image", "source": {"data": "AA=="}}],
            }],
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: Value = response.json().await.expect("json body");
    assert_eq!(body["type"], json!("error"), "{body}");
    assert_eq!(
        body["error"]["type"],
        json!("invalid_request_error"),
        "{body}"
    );
}
