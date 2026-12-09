//! The `mk` command-line tool: create topics, produce records and inspect the
//! cluster.
//!
//! The binary (`src/main.rs`) only parses arguments and wires stdio; all
//! logic is here so it can be tested against a fake broker.

pub mod admin;
pub mod args;
pub mod consume;
pub mod error;
pub mod produce;
mod rpc;
pub mod table;

use std::io::Write;

use mk_client::{Producer, ProducerConfig};
use tokio::io::AsyncBufRead;

pub use args::{Cli, Command};
pub use error::CliError;

/// Runs one parsed command, reading records from `input` and writing
/// results to `out` and diagnostics to `err`.
///
/// Returns `Ok(true)` if everything succeeded, `Ok(false)` if the command
/// finished but some part failed (some records, a missing topic, or a
/// partition whose offsets could not be read), and `Err` if it could not
/// run at all.
pub async fn run(
    cli: Cli,
    input: impl AsyncBufRead + Unpin,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<bool, CliError> {
    let timeout = cli.timeout();
    match cli.command {
        Command::Create(args) => {
            let admin = admin::Admin::new(cli.bootstrap, cli.client_id, timeout);
            match admin.create_topic(&args.topic, args.partitions).await {
                Ok(()) => {
                    let noun = if args.partitions == 1 {
                        "partition"
                    } else {
                        "partitions"
                    };
                    writeln!(
                        out,
                        "created topic {:?} with {} {noun}",
                        args.topic, args.partitions
                    )?;
                }
                Err(CliError::TopicExists(topic)) if args.if_not_exists => {
                    writeln!(out, "topic {topic:?} already exists")?;
                }
                Err(e) => return Err(e),
            }
            Ok(true)
        }
        Command::Produce(args) => {
            let producer = Producer::connect(ProducerConfig {
                bootstrap: cli.bootstrap,
                client_id: cli.client_id,
                request_timeout: timeout,
                ..ProducerConfig::default()
            })
            .await?;
            let summary = produce::run(&producer, &args, input, out, err).await?;
            writeln!(err, "{summary}")?;
            Ok(summary.failed == 0)
        }
        Command::Topics(args) => {
            let admin = admin::Admin::new(cli.bootstrap, cli.client_id, timeout);
            let metadata = admin.metadata(&args.topics).await?;
            write!(out, "{}", admin::topics_report(&metadata))?;
            let mut all_found = true;
            for wanted in &args.topics {
                if !metadata.topics.iter().any(|t| &t.name == wanted) {
                    writeln!(err, "topic {wanted:?} does not exist")?;
                    all_found = false;
                }
            }
            Ok(all_found)
        }
        Command::Offsets(args) => {
            let admin = admin::Admin::new(cli.bootstrap, cli.client_id, timeout);
            let offsets = admin.offsets(&args.topic, args.partition).await?;
            write!(out, "{}", admin::offsets_report(&args.topic, &offsets))?;
            Ok(offsets.iter().all(|o| o.range.is_ok()))
        }
        Command::Consume(args) => {
            let admin = admin::Admin::new(cli.bootstrap, cli.client_id.clone(), timeout);
            let summary = consume::run(&admin, &cli.client_id, timeout, &args, out, err).await?;
            Ok(summary.failed_partitions == 0)
        }
    }
}
