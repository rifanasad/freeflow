//! The `FREEFLOW_*` environment overlay.

use super::Config;

impl Config {
    /// Overlay `FREEFLOW_*` variables on top of the file values.
    pub fn apply_env(&mut self) {
        if let Ok(value) = std::env::var("FREEFLOW_BIND") {
            if !value.is_empty() {
                self.server.bind = value;
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_ADMIN_TOKEN") {
            self.server.admin_token = value;
        }
        if let Ok(value) = std::env::var("FREEFLOW_DIRECT") {
            self.egress.direct = parse_bool(&value).unwrap_or(self.egress.direct);
        }
        if let Ok(value) = std::env::var("FREEFLOW_RPM") {
            if let Ok(rpm) = value.parse::<u32>() {
                if rpm > 0 {
                    self.routing.rpm_per_egress = rpm;
                }
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_TRANSPORT_RETRY_SECS") {
            if let Ok(secs) = value.parse::<u64>() {
                self.routing.transport_retry_secs = secs;
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROBE_URL") {
            self.egress.probe_url = value.trim().to_string();
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROBE_URLS") {
            let urls: Vec<String> = value
                .split(',')
                .map(str::trim)
                .filter(|url| !url.is_empty())
                .map(str::to_string)
                .collect();
            if !urls.is_empty() {
                self.egress.probe_urls = urls;
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROBE_MAX_FAILURES") {
            if let Ok(failures) = value.parse::<u32>() {
                if failures > 0 {
                    self.egress.probe_max_failures = failures;
                }
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROBE_STALE_SECS") {
            if let Ok(secs) = value.parse::<u64>() {
                if secs > 0 {
                    self.egress.probe_stale_secs = secs;
                }
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_REQUIRE_VERIFIED") {
            self.egress.require_verified =
                parse_bool(&value).unwrap_or(self.egress.require_verified);
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROBE_BATCH") {
            if let Ok(batch) = value.parse::<usize>() {
                if batch > 0 {
                    self.egress.probe_batch = batch;
                }
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_PROXY_SOURCES") {
            let sources: Vec<String> = value
                .split(',')
                .map(str::trim)
                .filter(|source| !source.is_empty())
                .map(str::to_string)
                .collect();
            if !sources.is_empty() {
                self.egress.sources = sources;
            }
        }
        if let Ok(value) = std::env::var("FREEFLOW_MODELS") {
            let models: Vec<String> = value
                .split(',')
                .map(str::trim)
                .filter(|model| !model.is_empty())
                .map(str::to_string)
                .collect();
            if !models.is_empty() {
                self.routing.auto_chain = models;
            }
        }
    }
}

fn parse_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}