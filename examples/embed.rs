//! Embed the Freeflow gateway inside another Rust application.
//!
//! This example creates the shared `App` state, starts its background refresh
//! loop, and serves the Axum router from the host process.
//!
//! Available routes:
//! - `GET /healthz`, `GET /readyz`, and `GET /metrics`
//! - `GET /v1/models` and `GET /v1/models/{id}`
//! - `POST /v1/chat/completions`
//! - `GET /admin/stats` and `GET /admin/proxies`
//! - `POST /admin/reload`, `POST /admin/refresh`, and
//!   `POST /admin/proxies/refresh`
//!
//! CI compiles this file as a Cargo example target with
//! `cargo build --examples`.

use std::path::PathBuf;
use std::sync::Arc;

use freeflow::app::App;
use freeflow::config::Config;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> freeflow::Result<()> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("freeflow=info,warn"));
    if let Err(error) = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init()
    {
        eprintln!("tracing subscriber: {error}");
    }

    let mut config = Config::default();
    config.server.bind = "127.0.0.1:8899".to_string();
    let bind = config.bind_addr()?;

    // App::new validates the in-memory config and stores this path for a
    // later reload; startup does not require the file to exist.
    let config_path = PathBuf::from("freeflow.toml");
    let app: Arc<App> = App::new(config, config_path).await?;
    app.spawn_background();

    let listener = TcpListener::bind(bind).await?;
    let router = freeflow::api::router(app.clone()).await;

    println!("Freeflow embedded at http://{bind}");
    println!("  models:  http://{bind}/v1/models");
    println!("  chat:    http://{bind}/v1/chat/completions");
    println!("  metrics: http://{bind}/metrics");

    axum::serve(listener, router)
        .await
        .map_err(|error| freeflow::Error::Config(format!("serve: {error}")))?;
    Ok(())
}
