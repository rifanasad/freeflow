//! OpenCode CLI identity headers.
//!
//! The free tier is gated on looking like the official client, so requests
//! carry the same header set the CLI sends: a client tag, a 40-hex project
//! identity and a session id that is rotated on demand. Values are generated
//! locally; nothing here talks to the network.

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
}
