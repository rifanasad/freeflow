//! HTTP clients, one per egress endpoint, plus the direct client.
//!
//! Building a client is not free: each one owns a connection pool and a TLS
//! configuration. Clients are therefore cached by proxy key, and the cache is
//! cleared wholesale when it grows past a bound, which is cheaper than an LRU
//! and perfectly adequate because free proxies churn anyway.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use reqwest::{Client, Proxy};
use tokio::sync::RwLock;

use crate::error::{Error, Result};
use crate::proxy::Lease;

/// Bound on cached proxy clients.
const MAX_CLIENTS: usize = 512;

/// Client registry.
#[derive(Debug)]
pub struct Egress {
    direct: Arc<Client>,
    clients: RwLock<HashMap<String, Arc<Client>>>,
    connect_timeout: Duration,
    attempt_timeout: Duration,
}

impl Egress {
    /// Build the direct client and an empty proxy cache.
    pub fn new(connect_timeout: Duration, attempt_timeout: Duration) -> Result<Self> {
        let direct = Arc::new(build_client(None, connect_timeout)?);
        Ok(Self {
            direct,
            clients: RwLock::new(HashMap::new()),
            connect_timeout,
            attempt_timeout,
        })
    }

    /// Direct client, used for catalog and proxy-list downloads.
    pub fn direct(&self) -> Arc<Client> {
        Arc::clone(&self.direct)
    }

    /// Budget for one non-streaming attempt, and for the first byte of a
    /// streaming attempt.
    pub fn attempt_timeout(&self) -> Duration {
        self.attempt_timeout
    }

    /// Rebuild all clients after a configuration reload.
    pub fn reconfigure(
        &mut self,
        connect_timeout: Duration,
        attempt_timeout: Duration,
    ) -> Result<()> {
        self.connect_timeout = connect_timeout;
        self.attempt_timeout = attempt_timeout;
        self.direct = Arc::new(build_client(None, connect_timeout)?);
        self.clients.get_mut().clear();
        Ok(())
    }

    /// Client for one egress. `None` means direct.
    pub async fn client_for(&self, lease: Option<&Lease>) -> Result<Arc<Client>> {
        let Some(lease) = lease else {
            return Ok(Arc::clone(&self.direct));
        };
        let key = lease.key();
        let url = lease
            .entry()
            .to_url()
            .ok_or_else(|| Error::Transport(format!("bad proxy url for {key}")))?;
        self.client_for_url(&key, &url).await
    }

    /// Client for one proxy endpoint, cached by key.
    ///
    /// The liveness probe and the request path share this cache, so a probe
    /// never builds a second client for an endpoint already in use.
    pub async fn client_for_url(&self, key: &str, url: &str) -> Result<Arc<Client>> {
        if let Some(client) = self.clients.read().await.get(key) {
            return Ok(Arc::clone(client));
        }
        let client = Arc::new(build_client(Some(url.to_string()), self.connect_timeout)?);
        let mut clients = self.clients.write().await;
        if clients.len() >= MAX_CLIENTS {
            clients.clear();
        }
        clients.insert(key.to_string(), Arc::clone(&client));
        Ok(client)
    }
}

fn build_client(proxy_url: Option<String>, connect_timeout: Duration) -> Result<Client> {
    let mut builder = Client::builder()
        .connect_timeout(connect_timeout)
        .pool_max_idle_per_host(8)
        .pool_idle_timeout(Duration::from_secs(45))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .redirect(reqwest::redirect::Policy::limited(3))
        .http1_only();
    if let Some(url) = proxy_url {
        let proxy = Proxy::all(&url)
            .map_err(|err| Error::Transport(format!("proxy {url}: {err}")))?;
        builder = builder.proxy(proxy);
    }
    builder
        .build()
        .map_err(|err| Error::Transport(format!("client build: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn direct_client_is_reused() {
        let egress = Egress::new(Duration::from_secs(2), Duration::from_secs(5)).expect("egress");
        let a = egress.client_for(None).await.expect("client");
        let b = egress.client_for(None).await.expect("client");
        // Same pooled handle, no rebuild.
        assert!(Arc::ptr_eq(&a, &b));
    }

    #[tokio::test]
    async fn reconfigure_keeps_working() {
        let mut egress =
            Egress::new(Duration::from_secs(2), Duration::from_secs(5)).expect("egress");
        egress
            .reconfigure(Duration::from_secs(3), Duration::from_secs(6))
            .expect("reconfigure");
        assert!(egress.client_for(None).await.is_ok());
    }
}
