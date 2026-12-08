//! Command-line arguments.

use std::time::Duration;

use clap::{Args, Parser, Subcommand};

/// Mini Kafka command-line tool.
#[derive(Debug, Parser)]
#[command(name = "mk", version, about)]
pub struct Cli {
    /// Broker addresses to bootstrap from (host:port, comma-separated).
    #[arg(
        long,
        short,
        global = true,
        env = "MK_BOOTSTRAP",
        default_value = "localhost:9092",
        value_delimiter = ','
    )]
    pub bootstrap: Vec<String>,

    /// Client id sent in every request header.
    #[arg(long, global = true, default_value = "mk-cli")]
    pub client_id: String,

    /// Longest wait for one broker response, in milliseconds.
    #[arg(long, global = true, default_value_t = 10_000)]
    pub timeout_ms: u64,

    /// What to do.
    #[command(subcommand)]
    pub command: Command,
}

impl Cli {
    /// `--timeout-ms` as a duration.
    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.timeout_ms)
    }
}

/// The `mk` subcommands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Create a topic with a fixed number of partitions.
    Create(CreateArgs),
    /// Send stdin to a topic, one record per line.
    Produce(ProduceArgs),
    /// List brokers, topics, partitions and their leaders.
    Topics(TopicsArgs),
    /// Show the earliest and latest offset of each partition of a topic.
    Offsets(OffsetsArgs),
    /// Print a topic's messages as they arrive, one per line (no group).
    Consume(ConsumeArgs),
}

/// Arguments of `mk create`.
#[derive(Debug, Clone, Args)]
pub struct CreateArgs {
    /// Topic to create: lowercase letters, digits, '.', '_' and '-' only ('.'
    /// and '..' alone are reserved).
    pub topic: String,

    /// Number of partitions. It cannot be changed later.
    #[arg(long, default_value_t = 1)]
    pub partitions: i32,

    /// Succeed without changing anything if the topic already exists.
    #[arg(long)]
    pub if_not_exists: bool,
}

/// Arguments of `mk produce`.
#[derive(Debug, Clone, Args)]
pub struct ProduceArgs {
    /// Topic to produce to.
    pub topic: String,

    /// Key for every record (records with one key share a partition).
    #[arg(long, short, conflicts_with = "key_separator")]
    pub key: Option<String>,

    /// Split each line at the first SEP into key and value.
    #[arg(long, value_name = "SEP")]
    pub key_separator: Option<String>,

    /// Send every record to this partition.
    #[arg(long, short)]
    pub partition: Option<i32>,

    /// Print the partition and offset of every record.
    #[arg(long, short)]
    pub verbose: bool,
}

/// Arguments of `mk topics`.
#[derive(Debug, Clone, Args)]
pub struct TopicsArgs {
    /// Topics to show; all topics if none.
    pub topics: Vec<String>,
}

/// Arguments of `mk offsets`.
#[derive(Debug, Clone, Args)]
pub struct OffsetsArgs {
    /// Topic to inspect.
    pub topic: String,

    /// Only this partition.
    #[arg(long, short)]
    pub partition: Option<i32>,
}

/// Arguments of `mk consume`.
#[derive(Debug, Clone, Args)]
pub struct ConsumeArgs {
    /// Topic to read.
    pub topic: String,

    /// Only this partition; all partitions if not given.
    #[arg(long, short)]
    pub partition: Option<i32>,

    /// Start at the earliest stored offset instead of only new messages.
    #[arg(long)]
    pub from_beginning: bool,

    /// Stop after this many messages.
    #[arg(long, short = 'n', value_name = "N")]
    pub max_messages: Option<u64>,

    /// How long the broker may hold a Fetch open when there is nothing new
    /// (long-poll), in milliseconds.
    #[arg(long, default_value_t = 1_000)]
    pub max_wait_ms: u32,

    /// Print each message as KEY<SEP>VALUE (the input format of `mk produce
    /// --key-separator`).
    #[arg(long, value_name = "SEP", conflicts_with = "verbose")]
    pub key_separator: Option<String>,

    /// Print the partition, offset and key of every message.
    #[arg(long, short)]
    pub verbose: bool,
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("mk").chain(args.iter().copied()))
    }

    #[test]
    fn clap_definition_is_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn produce_with_global_options_anywhere() {
        let cli = parse(&[
            "produce",
            "chat",
            "-k",
            "room-1",
            "-b",
            "a:1,b:2",
            "--timeout-ms",
            "500",
        ])
        .unwrap();
        assert_eq!(cli.bootstrap, ["a:1", "b:2"]);
        assert_eq!(cli.timeout(), Duration::from_millis(500));
        let Command::Produce(args) = cli.command else {
            panic!("expected produce");
        };
        assert_eq!(args.topic, "chat");
        assert_eq!(args.key.as_deref(), Some("room-1"));
        assert!(!args.verbose);
    }

    #[test]
    fn key_and_key_separator_conflict() {
        assert!(parse(&["produce", "chat", "--key", "k", "--key-separator", ":"]).is_err());
    }

    #[test]
    fn defaults() {
        // The env var would override the default; this test only runs it
        // when the variable is unset.
        if std::env::var_os("MK_BOOTSTRAP").is_none() {
            let cli = parse(&["topics"]).unwrap();
            assert_eq!(cli.bootstrap, ["localhost:9092"]);
        }
        let cli = parse(&["topics", "chat", "stats"]).unwrap();
        assert_eq!(cli.client_id, "mk-cli");
        assert_eq!(cli.timeout(), Duration::from_secs(10));
        let Command::Topics(args) = cli.command else {
            panic!("expected topics");
        };
        assert_eq!(args.topics, ["chat", "stats"]);
    }

    #[test]
    fn create_defaults_and_flags() {
        assert!(parse(&["create"]).is_err());
        let Command::Create(args) = parse(&["create", "chat"]).unwrap().command else {
            panic!("expected create");
        };
        assert_eq!(args.topic, "chat");
        assert_eq!(args.partitions, 1);
        assert!(!args.if_not_exists);

        let cli = parse(&["create", "chat", "--partitions", "3", "--if-not-exists"]).unwrap();
        let Command::Create(args) = cli.command else {
            panic!("expected create");
        };
        assert_eq!(args.partitions, 3);
        assert!(args.if_not_exists);
    }

    #[test]
    fn consume_defaults_and_flags() {
        assert!(parse(&["consume"]).is_err());
        let Command::Consume(args) = parse(&["consume", "chat"]).unwrap().command else {
            panic!("expected consume");
        };
        assert_eq!(args.topic, "chat");
        assert_eq!(args.partition, None);
        assert!(!args.from_beginning);
        assert_eq!(args.max_messages, None);
        assert_eq!(args.max_wait_ms, 1_000);

        let cli = parse(&[
            "consume",
            "chat",
            "-p",
            "2",
            "--from-beginning",
            "-n",
            "5",
            "--key-separator",
            ":",
        ])
        .unwrap();
        let Command::Consume(args) = cli.command else {
            panic!("expected consume");
        };
        assert_eq!(args.partition, Some(2));
        assert!(args.from_beginning);
        assert_eq!(args.max_messages, Some(5));
        assert_eq!(args.key_separator.as_deref(), Some(":"));
        assert!(parse(&["consume", "chat", "-v", "--key-separator", ":"]).is_err());
    }

    #[test]
    fn offsets_needs_a_topic() {
        assert!(parse(&["offsets"]).is_err());
        let cli = parse(&["offsets", "chat", "-p", "2"]).unwrap();
        let Command::Offsets(args) = cli.command else {
            panic!("expected offsets");
        };
        assert_eq!(args.partition, Some(2));
    }
}
