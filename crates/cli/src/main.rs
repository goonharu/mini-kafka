//! `mk`: the Mini Kafka command-line tool. See `mk --help`.

use std::io::Write;
use std::process::ExitCode;

use clap::Parser;
use mk_cli::{Cli, run};
use tokio::io::BufReader;

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let input = BufReader::new(tokio::io::stdin());
    let mut out = std::io::stdout();
    let mut err = std::io::stderr();
    match run(cli, input, &mut out, &mut err).await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            // Nothing useful to do if stderr itself is gone.
            let _ = writeln!(err, "mk: {e}");
            ExitCode::FAILURE
        }
    }
}
