//! `mk-stats`: settings from the environment, then the group loop in
//! [`mk_stats::app`].

use std::process::ExitCode;

use mk_stats::app;
use mk_stats::config::Config;

#[tokio::main]
async fn main() -> ExitCode {
    let config = match Config::from_env() {
        Ok(config) => config,
        Err(e) => {
            eprintln!("mk-stats: {e}");
            return ExitCode::from(2);
        }
    };
    match app::run(config).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mk-stats: {e}");
            ExitCode::FAILURE
        }
    }
}
