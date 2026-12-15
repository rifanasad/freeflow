//! Axum router: OpenAI wire format plus an authenticated admin surface.

use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};

use crate::app::App;
use crate::dispatch;
use crate::error::{Error, Result};
use crate::model::{ChatRequest, ModelInfo, AUTO_MODEL};

/// Build the full router. The body limit is read once at startup.
pub async fn router(app: Arc<App>) -> Router {
    let limit = app.config().await.server.max_body_bytes.max(1024);
    // The Anthropic router carries its own state, so it is merged after the
    // OpenAI routes have taken theirs.
    let anthropic = crate::anthropic::router(Arc::clone(&app));
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/v1/models", get(list_models))
        .route("/v1/models/*id", get(get_model))
        .route("/v1/chat/completions", post(chat))
        .route("/admin/stats", get(stats))
        .route("/admin/reload", post(reload))
        .route("/admin/refresh", post(refresh))
        .route("/admin/proxies", get(proxies))
        .route("/admin/proxies/refresh", post(refresh))
        .with_state(app)
        .merge(anthropic)
        .layer(DefaultBodyLimit::max(limit))
}

async fn healthz() -> Json<Value> {
    Json(json!({"ok": true}))
}

async fn readyz(State(app): State<Arc<App>>) -> Response {
    let ready = app.ready().await;
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let payload = json!({
        "ready": ready,
        "uptime_secs": app.uptime(),
        "models": app.catalog.len(),
        "proxies": app.pool.len().await,
        "verified_proxies": app.pool.verified_count().await,
    });
    (status, Json(payload)).into_response()
}

async fn metrics(State(app): State<Arc<App>>) -> Response {
    let gauges = [
        (
            "freeflow_models",
            "Models in the catalog",
            app.catalog.len() as u64,
        ),
        (
            "freeflow_pool_proxies",
            "Retained proxy entries",
            app.pool.len().await as u64,
        ),
        (
            "freeflow_pool_available",
            "Proxies usable right now",
            app.pool.available().await as u64,
        ),
        (
            "freeflow_pool_verified",
            "Proxies that passed a liveness probe",
            app.pool.verified_count().await as u64,
        ),
        (
            "freeflow_cache_entries",
            "Live completion cache entries",
            app.cache.len() as u64,
        ),
        (
            "freeflow_uptime_seconds",
            "Seconds since start",
            app.uptime(),
        ),
    ];
    let text = app.metrics.render(app.version(), &gauges);
    let mut response = Response::new(Body::from(text));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    response
}

async fn list_models(State(app): State<Arc<App>>) -> Json<Value> {
    let models = app.catalog.snapshot();
    let mut data = Vec::with_capacity(models.len() + 1);
    data.push(json!(ModelInfo::auto(models.len())));
    for model in models {
        data.push(json!(model));
    }
    Json(json!({"object": "list", "data": data}))
}

async fn get_model(State(app): State<Arc<App>>, Path(id): Path<String>) -> Result<Json<Value>> {
    if id == AUTO_MODEL {
        return Ok(Json(json!(ModelInfo::auto(app.catalog.len()))));
    }
    match app.catalog.snapshot().into_iter().find(|model| model.id == id) {
        Some(model) => Ok(Json(json!(model))),
        None => Err(Error::UnknownModel(id)),
    }
}

async fn chat(State(app): State<Arc<App>>, body: Bytes) -> Response {
    app.metrics.request_started();
    match complete_chat(&app, body).await {
        Ok(response) => {
            app.metrics.request_ok();
            response
        }
        Err(err) => {
            app.metrics.request_failed();
            err.into_response()
        }
    }
}

async fn complete_chat(app: &Arc<App>, body: Bytes) -> Result<Response> {
    let value: Value = serde_json::from_slice(&body)
        .map_err(|err| Error::BadRequest(format!("invalid JSON body: {err}")))?;
    let request = ChatRequest::parse(value)?;

    if request.stream {
        let streamed = dispatch::stream(app, &request).await?;
        app.metrics.stream_committed();
        return Ok(build_response(
            streamed.status,
            &streamed.content_type,
            streamed.body,
            &streamed.label,
            None,
        ));
    }

    let completed = dispatch::complete(app, &request).await?;
    Ok(build_response(
        completed.status,
        &completed.content_type,
        Body::from(completed.body),
        &completed.label,
        Some(completed.cached),
    ))
}

fn build_response(
    status: StatusCode,
    content_type: &str,
    body: Body,
    label: &str,
    cached: Option<bool>,
) -> Response {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    let headers = response.headers_mut();
    let content_type = if content_type.trim().is_empty() {
        "application/json"
    } else {
        content_type
    };
    if let Ok(value) = HeaderValue::from_str(content_type) {
        headers.insert(header::CONTENT_TYPE, value);
    }
    if let Ok(value) = HeaderValue::from_str(label) {
        headers.insert("x-freeflow-model", value);
    }
    if let Some(cached) = cached {
        headers.insert(
            "x-freeflow-cache",
            HeaderValue::from_static(if cached { "hit" } else { "miss" }),
        );
    }
    if content_type.starts_with("text/event-stream") {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
    }
    response
}

async fn stats(State(app): State<Arc<App>>, headers: HeaderMap) -> Result<Json<Value>> {
    authorize(&app, &headers).await?;
    let config = app.config().await;
    let snapshot = app.metrics.snapshot();
    Ok(Json(json!({
        "version": app.version(),
        "uptime_secs": app.uptime(),
        "ready": app.ready().await,
        "catalog": {
            "models": app.catalog.len(),
            "updated_at": app.catalog.updated_at(),
        },
        "pool": {
            "proxies": app.pool.len().await,
            "available": app.pool.available().await,
            "verified": app.pool.verified_count().await,
            "require_verified": config.egress.require_verified,
            "last_refresh": app.last_pool_refresh(),
            "direct": config.egress.direct,
            "max_proxies": config.egress.max_proxies,
            "cooldown_secs": config.egress.cooldown_secs,
            "sources": config.egress.sources.len(),
        },
        "cache": {
            "enabled": app.cache.enabled(),
            "entries": app.cache.len(),
            "ttl_secs": config.cache.ttl_secs,
            "max_entries": config.cache.max_entries,
        },
        "routing": {
            "rpm_per_egress": config.routing.rpm_per_egress,
            "attempts_per_model": config.routing.attempts_per_model,
            "max_candidates": config.routing.max_candidates,
            "allow_fallback": config.routing.allow_fallback,
        },
        "metrics": snapshot,
    })))
}

async fn reload(State(app): State<Arc<App>>, headers: HeaderMap) -> Result<Json<Value>> {
    authorize(&app, &headers).await?;
    let report = app.reload().await?;
    Ok(Json(json!(report)))
}

async fn refresh(State(app): State<Arc<App>>, headers: HeaderMap) -> Result<Json<Value>> {
    authorize(&app, &headers).await?;
    let report = app.refresh_all().await;
    Ok(Json(json!(report)))
}

async fn proxies(State(app): State<Arc<App>>, headers: HeaderMap) -> Result<Json<Value>> {
    authorize(&app, &headers).await?;
    let snapshot = app.pool.snapshot().await;
    Ok(Json(json!({
        "count": snapshot.len(),
        "data": snapshot,
    })))
}

async fn authorize(app: &App, headers: &HeaderMap) -> Result<()> {
    let expected = app.admin_token().await;
    if expected.is_empty() {
        return Ok(());
    }
    let presented = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim)
        .unwrap_or_default();
    if constant_time_eq(presented.as_bytes(), expected.as_bytes()) {
        Ok(())
    } else {
        Err(Error::Unauthorized)
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right) {
        diff |= a ^ b;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_eq_matches() {
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secrez"));
        assert!(!constant_time_eq(b"secret", b"secre"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn response_sets_identity_and_cache_headers() {
        let response = build_response(
            StatusCode::OK,
            "application/json",
            Body::from("{}"),
            "oc/model",
            Some(true),
        );
        assert_eq!(
            response.headers().get("x-freeflow-model").and_then(|v| v.to_str().ok()),
            Some("oc/model")
        );
        assert_eq!(
            response.headers().get("x-freeflow-cache").and_then(|v| v.to_str().ok()),
            Some("hit")
        );
    }

    #[test]
    fn event_streams_are_not_cached_by_proxies() {
        let response = build_response(
            StatusCode::OK,
            "text/event-stream",
            Body::empty(),
            "oc/model",
            None,
        );
        assert!(response.headers().get(header::CACHE_CONTROL).is_some());
        assert!(response.headers().get("x-freeflow-cache").is_none());
    }
}
