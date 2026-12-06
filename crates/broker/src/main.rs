//! `mk-broker` binary. Settings: see `mk_broker::config`. Log level:
//! `RUST_LOG` (default `info`).

use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use etcd_client::{Client, ConnectOptions};
use mk_broker::registry::{self, RegistryConfig};
use mk_broker::{Args, Config, Result, broker_id};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let config: Config = Args::parse().into_config()?;
    broker_id::check_or_write_broker_id(&config.data_dir, config.broker_id)?;
    tracing::info!(
        broker_id = config.broker_id,
        bind = %config.bind_addr,
        advertised = %config.advertised_addr,
        data_dir = %config.data_dir.display(),
        "starting broker"
    );

    let etcd = Client::connect(
        &config.etcd_endpoints,
        Some(ConnectOptions::new().with_connect_timeout(Duration::from_secs(5))),
    )
    .await?;
    let registration = registry::register(
        etcd,
        config.broker_id,
        &config.advertised_addr,
        RegistryConfig::default(),
    )
    .await?;

    shutdown_signal().await;
    tracing::info!("shutting down");
    registration.shutdown().await
}

/// Waits for Ctrl-C or, on Unix, SIGTERM (what `docker stop` sends).
async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::warn!("cannot listen for Ctrl-C: {e}");
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let term = async {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(e) => {
                tracing::warn!("cannot listen for SIGTERM: {e}");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = term => {}
    }
}
