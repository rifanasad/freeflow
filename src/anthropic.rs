//! Anthropic Messages API compatibility layer: `POST /v1/messages` converts
//! Anthropic requests to OpenAI chat-completions, runs them through
//! [`crate::dispatch`], and renders responses back in Anthropic form.
//!
//! [`convert`] holds the request/answer translation, [`sse`] the streaming
//! translation.

mod convert;
mod sse;

use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use serde_json::{json, Value};

use crate::app::App;
use crate::dispatch;
use crate::error::Error;
use crate::model::AUTO_MODEL;

use convert::{convert_completion, convert_request};
use sse::build_stream_response;

/// Build the Anthropic compatibility router exposing `POST /v1/messages`.
pub fn router(app: Arc<App>) -> Router {
    Router::new().route("/v1/messages", post(messages)).with_state(app)
}

/// Error rendered in the Anthropic envelope.
#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    kind: &'static str,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, kind: &'static str, message: impl Into<String>) -> Self {
        Self { status, kind, message: message.into() }
    }

    fn response(self) -> Response {
        let Self { status, kind, message } = self;
        let payload = json!({"type": "error", "error": {"type": kind, "message": message}});
        let mut response = Response::new(Body::from(payload.to_string()));
        *response.status_mut() = status;
        response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        response
    }
}

impl From<Error> for ApiError {
    fn from(err: Error) -> Self {
        let message = err.to_string();
        match err {
            Error::BadRequest(_) => Self::new(StatusCode::BAD_REQUEST, "invalid_request_error", message),
            Error::UnknownModel(_) => Self::new(StatusCode::NOT_FOUND, "not_found_error", message),
            Error::Upstream { status, .. } => {
                let kind = if status == 429 { "rate_limit_error" } else { "api_error" };
                Self::new(
                    StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                    kind,
                    message,
                )
            }
            Error::Transport(_) | Error::Timeout(_) | Error::Io(_) | Error::Exhausted(_) => Self::new(
                StatusCode::from_u16(529).unwrap_or(StatusCode::SERVICE_UNAVAILABLE),
                "overloaded_error",
                message,
            ),
            Error::Config(_) => Self::new(StatusCode::INTERNAL_SERVER_ERROR, "api_error", message),
            Error::Json(_) => Self::new(StatusCode::BAD_GATEWAY, "api_error", message),
            Error::Unauthorized => Self::new(StatusCode::UNAUTHORIZED, "invalid_request_error", message),
        }
    }
}

fn bad(message: impl Into<String>) -> Error {
    Error::BadRequest(message.into())
}

/// The requested model, or `auto` when the field is absent, null, or blank.
fn requested_model(value: &Value) -> Result<String, Error> {
    match value.get("model") {
        None | Some(Value::Null) => Ok(AUTO_MODEL.to_string()),
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() { Ok(AUTO_MODEL.to_string()) } else { Ok(trimmed.to_string()) }
        }
        Some(_) => Err(bad("model must be a string")),
    }
}

async fn messages(State(app): State<Arc<App>>, body: Bytes) -> Response {
    app.metrics.request_started();
    match handle(&app, body).await {
        Ok(response) => {
            app.metrics.request_ok();
            response
        }
        Err(err) => {
            app.metrics.request_failed();
            err.response()
        }
    }
}

async fn handle(app: &Arc<App>, body: Bytes) -> Result<Response, ApiError> {
    let value: Value = serde_json::from_slice(&body)
        .map_err(|err| bad(format!("invalid JSON body: {err}")))?;
    let requested = requested_model(&value)?;
    let config = app.config().await;
    let model = match app.catalog.resolve(&requested, &config) {
        Ok(candidates) if !candidates.is_empty() => requested,
        _ => AUTO_MODEL.to_string(),
    };
    let request = convert_request(&value, &model)?;
    if request.stream {
        let streamed = dispatch::stream(app, &request).await?;
        app.metrics.stream_committed();
        return Ok(build_stream_response(streamed));
    }
    let completed = dispatch::complete(app, &request).await?;
    let upstream: Value = serde_json::from_slice(&completed.body).map_err(Error::Json)?;
    let payload = convert_completion(&upstream, &completed.label)?;
    Ok(build_json_response(completed.status, &payload, &completed.label, Some(completed.cached)))
}

fn build_json_response(status: StatusCode, payload: &Value, label: &str, cached: Option<bool>) -> Response {
    let mut response = Response::new(Body::from(payload.to_string()));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if let Ok(value) = HeaderValue::from_str(label) { headers.insert("x-freeflow-model", value); }
    if let Some(cached) = cached {
        let flag = if cached { "hit" } else { "miss" };
        headers.insert("x-freeflow-cache", HeaderValue::from_static(flag));
    }
    response
}
