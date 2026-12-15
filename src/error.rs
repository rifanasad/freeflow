//! Error type shared by every layer, rendered as an OpenAI-style envelope.

use std::error::Error as StdError;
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
    ///
    /// `402` is included: the Pollinations anonymous lane answers a per-network
    /// `FREE_LIMIT` with it, and a different egress IP is a fresh window.
    pub fn retryable(&self) -> bool {
        match self {
            Self::Upstream { status, .. } => {
                matches!(*status, 401 | 402 | 403 | 408 | 409 | 425 | 429 | 500..=599)
            }
            Self::Transport(_) | Self::Io(_) | Self::Timeout(_) => true,
            _ => false,
        }
    }

    /// Whether trying a different model (not just a different egress) may help.
    ///
    /// `400` covers an invalid model id — Pollinations answers a dead alias
    /// with `400 Invalid model or alias`, and another candidate may serve it.
    /// `413` is the anonymous Pollinations per-payload ceiling, where a
    /// provider with a larger budget can still answer.
    pub fn model_switchable(&self) -> bool {
        match self {
            Self::Upstream { status, .. } => {
                matches!(*status, 400 | 401 | 403 | 404 | 413 | 429 | 500..=599)
            }
            Self::UnknownModel(_) => true,
            _ => false,
        }
    }
}

impl From<reqwest::Error> for Error {
    fn from(value: reqwest::Error) -> Self {
        let chain = describe_chain(&value);
        let message = if value.is_timeout() {
            format!("timeout: {chain}")
        } else if value.is_connect() {
            format!("connect: {chain}")
        } else {
            chain
        };
        Self::Transport(message)
    }
}

/// Flatten an error and its sources into one line.
///
/// `reqwest` keeps the interesting part in the source chain: the top level
/// only says "error sending request", while the cause is "No route to host",
/// a certificate problem or a proxy handshake error. The whole chain is kept,
/// because on a phone the difference between those causes decides what to
/// fix next.
fn describe_chain(error: &dyn StdError) -> String {
    let mut parts = vec![error.to_string()];
    let mut source = error.source();
    while let Some(err) = source {
        let text = err.to_string();
        if !parts.contains(&text) {
            parts.push(text);
        }
        source = err.source();
    }
    parts.join(": ")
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
