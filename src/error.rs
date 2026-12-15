//! Error type shared by every layer, rendered as an OpenAI-style envelope.

use std::time::Duration;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;

/// Result alias used across the crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything that can go wrong on the request path.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The client sent something that cannot be routed.
    #[error("bad request: {0}")]
    BadRequest(String),
    /// The requested model id is not in the catalog and has no provider prefix.
    #[error("model {0:?} is not available")]
    UnknownModel(String),
    /// Admin token mismatch.
    #[error("unauthorized")]
    Unauthorized,
    /// Every candidate and every egress was rate limited or failed.
    #[error("all candidates exhausted: {0}")]
    Exhausted(String),
    /// Upstream replied with a status we cannot retry past.
    #[error("upstream {status}: {message}")]
    Upstream { status: u16, message: String },
    /// The total request budget elapsed.
    #[error("request budget elapsed after {0:?}")]
    Timeout(Duration),
    /// I/O failure while streaming a body.
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    /// Transport failure talking to an upstream.
    #[error("transport: {0}")]
    Transport(String),
    /// Malformed JSON in a config file, catalog or response.
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    /// Config file problem.
    #[error("config: {0}")]
    Config(String),
}

impl Error {
    /// HTTP status this error maps to.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::UnknownModel(_) => StatusCode::NOT_FOUND,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::Exhausted(_) => StatusCode::TOO_MANY_REQUESTS,
            Self::Upstream { status, .. } => {
                StatusCode::from_u16(*status).unwrap_or(StatusCode::BAD_GATEWAY)
            }
            Self::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
            Self::Io(_) => StatusCode::BAD_GATEWAY,
            Self::Transport(_) => StatusCode::BAD_GATEWAY,
            Self::Json(_) => StatusCode::BAD_GATEWAY,
            Self::Config(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// Stable machine-readable error code.
    pub fn code(&self) -> &'static str {
        match self {
            Self::BadRequest(_) => "bad_request",
            Self::UnknownModel(_) => "model_not_found",
            Self::Unauthorized => "unauthorized",
            Self::Exhausted(_) => "rate_limited",
            Self::Upstream { .. } => "upstream_error",
            Self::Timeout(_) => "timeout",
            Self::Io(_) => "io_error",
            Self::Transport(_) => "transport_error",
            Self::Json(_) => "bad_gateway",
            Self::Config(_) => "config_error",
        }
    }

    /// Whether another egress or candidate could plausibly succeed.
    pub fn retryable(&self) -> bool {
        match self {
            Self::Upstream { status, .. } => {
                matches!(*status, 401 | 403 | 408 | 409 | 425 | 429 | 500..=599)
            }
            Self::Transport(_) | Self::Io(_) | Self::Timeout(_) => true,
            _ => false,
        }
    }

    /// Whether trying a different model (not just a different egress) may help.
    pub fn model_switchable(&self) -> bool {
        match self {
            Self::Upstream { status, .. } => {
                matches!(*status, 401 | 403 | 404 | 429 | 500..=599)
            }
            Self::UnknownModel(_) => true,
            _ => false,
        }
    }
}

impl From<reqwest::Error> for Error {
    fn from(value: reqwest::Error) -> Self {
        let message = if value.is_timeout() {
            format!("timeout: {value}")
        } else if value.is_connect() {
            format!("connect: {value}")
        } else {
            value.to_string()
        };
        Self::Transport(message)
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = self.status();
        let payload = json!({
            "error": {
                "message": self.to_string(),
                "type": self.code(),
                "code": status.as_u16(),
            }
        });
        (status, Json(payload)).into_response()
    }
}
