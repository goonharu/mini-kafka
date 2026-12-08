//! `mk-broker` binary. Settings: see `mk_broker::config`. Log level:
//! `RUST_LOG` (default `info`).

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use etcd_client::{Client, ConnectOptions};
use mk_broker::cluster::Cluster;
use mk_broker::dispatch::Dispatcher;
use mk_broker::partitions::Partitions;
use mk_broker::registry::{self, RegistryConfig};
use mk_broker::server;
use mk_broker::{Args, Config, Result, broker_id};
use mk_storage::{LogConfig, LogManager};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        // No color codes in `docker compose logs` or redirected output.
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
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
    // Refuses a data dir that already holds partition logs: reopening them
    // is not built yet (PLAN §5 stretch 2), so a restart needs a fresh dir.
    let logs = Arc::new(LogManager::open(&config.data_dir, LogConfig::default())?);
    tracing::info!(
        broker_id = config.broker_id,
        bind = %config.bind_addr,
        advertised = %config.advertised_addr,
        data_dir = %config.data_dir.display(),
        "starting broker"
    );

    // Listen before registering: once the key is in etcd, clients may connect.
    let listener = TcpListener::bind(config.bind_addr).await?;
    tracing::info!(addr = %listener.local_addr()?, "listening");

    let etcd = Client::connect(
        &config.etcd_endpoints,
        Some(ConnectOptions::new().with_connect_timeout(Duration::from_secs(5))),
    )
    .await?;
    let cluster = Cluster::new(etcd.clone());
    let partitions = Partitions::new(config.broker_id, cluster.clone(), logs);
    let dispatcher = Dispatcher::new(cluster, partitions);
    let registration = registry::register(
        etcd,
        config.broker_id,
        &config.advertised_addr,
        RegistryConfig::default(),
    )
    .await?;

    let (stop, stop_rx) = watch::channel(false);
    let server = tokio::spawn(server::serve(listener, Arc::new(dispatcher), stop_rx));

    shutdown_signal().await;
    tracing::info!("shutting down");
    // Unregister first so clients stop routing here, then drain connections.
    let unregistered = registration.shutdown().await;
    let _ = stop.send(true);
    if let Err(e) = server.await {
        tracing::warn!("server task ended abnormally: {e}");
    }
    unregistered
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
