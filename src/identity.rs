//! OpenCode CLI identity headers.
//!
//! The free tier is gated on looking like the official client, so requests
//! carry the same header set the CLI sends: a client tag, a 40-hex project
//! identity and a session id that is rotated on demand. Values are generated
//! locally; nothing here talks to the network.

use std::sync::OnceLock;

use axum::http::{HeaderMap, HeaderName, HeaderValue};
use rand::RngCore;

const CLIENT: &str = "cli";
/// User agent the official CLI sends; the free tiers gate on it.
pub const USER_AGENT: &str = "opencode/latest/2.3.0/cli";

const BASE62: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// Project identity plus the static header set.
#[derive(Debug, Clone)]
pub struct Identity {
    project: String,
}

impl Identity {
    /// Generate a fresh project identity.
    pub fn new() -> Self {
        Self {
            project: random_hex(20),
        }
    }

    /// The 40-hex project id sent as `x-opencode-project`.
    pub fn project(&self) -> &str {
        &self.project
    }

    /// Generate a session id in the shape the CLI uses (`ses_` + hex + base62).
    pub fn session() -> String {
        format!("ses_{}{}", random_hex(6), random_base62(14))
    }

    /// Copy the identity headers into `headers`.
    ///
    /// Mirrors the CLI: the session id is repeated on the alias headers so
    /// gateways that key on any one of them see a consistent session.
    pub fn apply(&self, headers: &mut HeaderMap, session: &str) {
        let pairs: [(&'static str, &str); 7] = [
            ("user-agent", USER_AGENT),
            ("x-opencode-client", CLIENT),
            ("x-opencode-project", &self.project),
            ("x-opencode-session-id", session),
            ("x-opencode-session", session),
            ("x-session-affinity", session),
            ("x-session-id", session),
        ];
        for (name, value) in pairs {
            let name = HeaderName::from_static(name);
            if let Ok(value) = HeaderValue::from_str(value) {
                headers.insert(name, value);
            }
        }
    }
}

impl Default for Identity {
    fn default() -> Self {
        Self::new()
    }
}

fn random_hex(bytes: usize) -> String {
    let mut buffer = vec![0u8; bytes];
    rand::thread_rng().fill_bytes(&mut buffer);
    let mut out = String::with_capacity(bytes * 2);
    for byte in buffer {
        out.push(char::from(b"0123456789abcdef"[usize::from(byte >> 4)]));
        out.push(char::from(b"0123456789abcdef"[usize::from(byte & 0x0f)]));
    }
    out
}

fn random_base62(len: usize) -> String {
    let mut buffer = vec![0u8; len];
    rand::thread_rng().fill_bytes(&mut buffer);
    buffer
        .into_iter()
        .map(|byte| char::from(BASE62[usize::from(byte) % BASE62.len()]))
        .collect()
}

/// The process-stable trace root the CLI's telemetry carries.
fn trace_root() -> &'static str {
    static ROOT: OnceLock<String> = OnceLock::new();
    ROOT.get_or_init(|| random_hex(16))
}

/// Headers for one upstream attempt on an identity lane.
///
/// The project and the session are rotated together per attempt, the way the
/// CLI refreshes both after a `429`, so no two attempts correlate. The trace
/// headers keep the request shape: a process-stable root, a fresh span and
/// parent per attempt.
pub fn attempt_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    let identity = Identity::new();
    identity.apply(&mut headers, &Identity::session());
    let root = trace_root();
    let span = random_hex(8);
    let parent = random_hex(8);
    if let Ok(value) = HeaderValue::from_str(&format!("{root}-{span}-1-{parent}")) {
        headers.insert(HeaderName::from_static("b3"), value);
    }
    if let Ok(value) = HeaderValue::from_str(&format!("00-{root}-{span}-01")) {
        headers.insert(HeaderName::from_static("traceparent"), value);
    }
    headers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_is_forty_hex() {
        let identity = Identity::new();
        assert_eq!(identity.project().len(), 40);
        assert!(identity.project().chars().all(|ch| ch.is_ascii_hexdigit()));
    }

    #[test]
    fn sessions_are_unique_and_prefixed() {
        let a = Identity::session();
        let b = Identity::session();
        assert!(a.starts_with("ses_"));
        assert_eq!(a.len(), 4 + 12 + 14);
        assert_ne!(a, b);
    }

    #[test]
    fn headers_are_complete() {
        let identity = Identity::new();
        let mut headers = HeaderMap::new();
        let session = Identity::session();
        identity.apply(&mut headers, &session);
        assert_eq!(headers.get("x-opencode-client").map(|v| v.as_bytes()), Some(&b"cli"[..]));
        assert_eq!(headers.get("x-opencode-project").map(|v| v.as_bytes()), Some(identity.project().as_bytes()));
        assert_eq!(
            headers.get("x-opencode-session-id").map(|v| v.as_bytes()),
            Some(session.as_bytes())
        );
        assert_eq!(
            headers.get("x-session-affinity").map(|v| v.as_bytes()),
            Some(session.as_bytes())
        );
    }

    #[test]
    fn attempt_headers_rotate_identity_and_carry_the_trace_shape() {
        let a = attempt_headers();
        let b = attempt_headers();
        // The project and session rotate per attempt ...
        assert_ne!(
            a.get("x-opencode-project").unwrap(),
            b.get("x-opencode-project").unwrap()
        );
        assert_ne!(
            a.get("x-opencode-session-id").unwrap(),
            b.get("x-opencode-session-id").unwrap()
        );
        // ... while the trace root stays stable and b3/traceparent agree.
        let b3: Vec<&str> = a.get("b3").unwrap().to_str().unwrap().split('-').collect();
        let trace: Vec<&str> = a
            .get("traceparent")
            .unwrap()
            .to_str()
            .unwrap()
            .split('-')
            .collect();
        assert_eq!(b3[0], trace[1], "trace root must match");
        assert_eq!(b3[1], trace[2], "span must match");
        assert_eq!(trace[0], "00");
        assert_eq!(trace[3], "01");
        assert_eq!(
            a.get("x-opencode-client").and_then(|value| value.to_str().ok()),
            Some("cli")
        );
    }
}
