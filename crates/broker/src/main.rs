//! `mk-broker` binary. Settings: see `mk_broker::config`. Log level:
//! `RUST_LOG` (default `info`).

use std::process::ExitCode;

use clap::Parser;
use mk_broker::{Args, broker_id};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let config = match Args::parse().into_config() {
        Ok(config) => config,
        Err(e) => {
            tracing::error!("{e}");
            return ExitCode::FAILURE;
        }
    };
    if let Err(e) = broker_id::check_or_write_broker_id(&config.data_dir, config.broker_id) {
        tracing::error!("{e}");
        return ExitCode::FAILURE;
    }
    tracing::info!(
        broker_id = config.broker_id,
        bind = %config.bind_addr,
        advertised = %config.advertised_addr,
        data_dir = %config.data_dir.display(),
        "broker configured"
    );
    ExitCode::SUCCESS
}
