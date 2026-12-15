//! freeflow binary: argument parsing, wiring, graceful shutdown.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use freeflow::api;
use freeflow::app::App;
use freeflow::config::Config;
use freeflow::{Error, Result};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

/// Default config path, relative to the working directory.
const DEFAULT_CONFIG: &str = "freeflow.toml";

#[tokio::main]
async fn main() -> ExitCode {
    init_tracing();
    ensure_ca_bundle();
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("freeflow: {err}");
            ExitCode::FAILURE
        }
    }
}

fn init_tracing() {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("freeflow=info,warn"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();
}

/// Point the TLS layer at the Termux CA bundle.
///
/// BoringSSL loads the system CA file from the standard location, which Termux
/// does not provide; its roots live in `$PREFIX/etc/tls/cert.pem`. Setting
/// `SSL_CERT_FILE` makes the connector pick them up. A no-op when the variable
/// is already set or the bundle is absent, so desktop and CI are untouched.
fn ensure_ca_bundle() {
    if std::env::var_os("SSL_CERT_FILE").is_some() {
        return;
    }
    let Ok(prefix) = std::env::var("PREFIX") else {
        return;
    };
    let path = PathBuf::from(prefix).join("etc/tls/cert.pem");
    if path.is_file() {
        std::env::set_var("SSL_CERT_FILE", &path);
    }
}

async fn run(args: Vec<String>) -> Result<()> {
    let mut config_path = std::env::var("FREEFLOW_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(DEFAULT_CONFIG));
    let mut print_config = false;
    let mut check = false;

    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--config" | "-c" => {
                index += 1;
                let Some(value) = args.get(index) else {
                    return Err(Error::Config("--config needs a path".to_string()));
                };
                config_path = PathBuf::from(value);
            }
            "--print-config" => print_config = true,
            "--check" => check = true,
            "--version" | "-V" => {
                println!("freeflow {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            "--help" | "-h" => {
                print_help();
                return Ok(());
            }
            other => {
                return Err(Error::Config(format!(
                    "unknown argument {other:?}; try --help"
                )));
            }
        }
        index += 1;
    }

    let config = Config::load(&config_path)?;
    if print_config {
        print!("{}", config.to_toml()?);
        return Ok(());
    }
    if check {
        println!(
            "config ok: {} ({} providers, {} proxy sources)",
            config_path.display(),
            config.enabled_providers().len(),
            config.egress.sources.len()
        );
        return Ok(());
    }
    serve(config, config_path).await
}

async fn serve(config: Config, config_path: PathBuf) -> Result<()> {
    let bind = config.bind_addr()?;
    let app = App::new(config, config_path).await?;
    app.spawn_background();

    let listener = TcpListener::bind(bind)
        .await
        .map_err(|err| Error::Config(format!("bind {bind}: {err}")))?;
    let local = listener
        .local_addr()
        .map_err(|err| Error::Config(format!("local addr: {err}")))?;
    let router = api::router(Arc::clone(&app)).await;

    tracing::info!(%local, models = app.catalog.len(), "freeflow listening");
    println!("freeflow {} listening on http://{local}", app.version());
    println!("  models:  http://{local}/v1/models");
    println!("  chat:    http://{local}/v1/chat/completions");
    println!("  metrics: http://{local}/metrics");
    println!("  admin:   http://{local}/admin/stats");

    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|err| Error::Config(format!("serve: {err}")))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_ok() {
            tracing::info!("received SIGINT, shutting down");
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
                tracing::info!("received SIGTERM, shutting down");
            }
            Err(err) => tracing::warn!("SIGTERM handler: {err}"),
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

fn print_help() {
    println!(
        "freeflow {version} - OpenAI-compatible gateway that spreads free-model \
         traffic across a rotating pool of free egress proxies

USAGE:
    freeflow [OPTIONS]

OPTIONS:
    -c, --config <PATH>   Config file [env: FREEFLOW_CONFIG=] [default: freeflow.toml]
        --print-config    Print the effective configuration and exit
        --check           Validate the configuration and exit
    -V, --version         Print the version and exit
    -h, --help            Print this help

ENVIRONMENT:
    FREEFLOW_BIND, FREEFLOW_ADMIN_TOKEN, FREEFLOW_DIRECT, FREEFLOW_RPM,
    FREEFLOW_PROXY_SOURCES, FREEFLOW_MODELS, RUST_LOG
",
        version = env!("CARGO_PKG_VERSION")
    );
}
