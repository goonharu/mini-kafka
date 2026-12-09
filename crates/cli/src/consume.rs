//! `mk consume`: print a topic's messages as they arrive.
//!
//! Assign mode (D14) with no group and no etcd: every partition is read
//! directly, each on its own connection (D5), in the Kafka paper's pull model.
//! The reader keeps its own position and commits nothing.
//!
//! This is the CLI's own small fetch loop; it can move onto Track 2's consumer
//! (assign mode in `mk-client`) once that lands. [`PartitionReader`] is
//! public so the chat app can read its room's partition the same way.

use std::borrow::Cow;
use std::io::Write;
use std::time::Duration;

use bytes::Bytes;
use mk_client::Connection;
use mk_protocol::{
    ErrorCode, FetchRequest, ListOffsetsRequest, Message, Request, Response, decode_message_set,
};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::admin::Admin;
use crate::args::ConsumeArgs;
use crate::error::CliError;

/// Most bytes asked for per Fetch: one largest message (D6). The broker
/// returns at least one whole message even past this (D5).
const FETCH_MAX_BYTES: i32 = 1024 * 1024;
/// First wait after a failed step; doubles up to [`MAX_BACKOFF`].
const FIRST_BACKOFF: Duration = Duration::from_millis(200);
/// Longest wait between retries.
const MAX_BACKOFF: Duration = Duration::from_secs(5);
/// Pause after an empty Fetch, so a broker that answers at once instead of
/// long-polling is not asked in a tight loop.
const IDLE_PAUSE: Duration = Duration::from_millis(100);

/// How each message is printed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Format {
    /// The value only.
    Value,
    /// `KEY<SEP>VALUE`, the input format of `mk produce --key-separator`.
    KeyValue(String),
    /// Partition, offset, key and value.
    Verbose,
}

impl Format {
    /// The format `args` ask for.
    pub fn from_args(args: &ConsumeArgs) -> Self {
        match (&args.key_separator, args.verbose) {
            (Some(sep), _) => Self::KeyValue(sep.clone()),
            (None, true) => Self::Verbose,
            (None, false) => Self::Value,
        }
    }

    /// One output line for `message` from `partition`, without the newline.
    /// Bytes that are not UTF-8 are replaced; a null key or value prints as
    /// nothing.
    pub fn line(&self, partition: i32, message: &Message) -> String {
        let value = text(message.value.as_ref());
        match self {
            Self::Value => value.into_owned(),
            Self::KeyValue(sep) => format!("{}{sep}{value}", text(message.key.as_ref())),
            Self::Verbose => match &message.key {
                Some(key) => format!(
                    "partition {partition} offset {} key {}: {value}",
                    message.offset,
                    text(Some(key))
                ),
                None => format!("partition {partition} offset {}: {value}", message.offset),
            },
        }
    }
}

/// A key or value as text.
fn text(bytes: Option<&Bytes>) -> Cow<'_, str> {
    bytes.map_or(Cow::Borrowed(""), |b| String::from_utf8_lossy(b))
}

/// What a consume run ended with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Summary {
    /// Messages printed.
    pub messages: u64,
    /// Partitions that stopped on an error they cannot recover from.
    pub failed_partitions: usize,
}

/// Prints messages of `args.topic` to `out` until `args.max_messages` are
/// printed or every partition reader has stopped. Warnings and errors go to
/// `err`.
///
/// Fails at once if the topic or the asked-for partition does not exist.
pub async fn run(
    admin: &Admin,
    client_id: &str,
    timeout: Duration,
    args: &ConsumeArgs,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<Summary, CliError> {
    let mut summary = Summary {
        messages: 0,
        failed_partitions: 0,
    };
    if args.max_messages == Some(0) {
        return Ok(summary);
    }
    let partitions = partitions_to_read(admin, &args.topic, args.partition).await?;
    let format = Format::from_args(args);

    let (events, mut received) = mpsc::channel(1024);
    // Dropping the set at return aborts every reader.
    let mut readers = JoinSet::new();
    for partition in partitions {
        let reader = PartitionReader {
            admin: admin.clone(),
            client_id: client_id.to_owned(),
            topic: args.topic.clone(),
            partition,
            start: if args.from_beginning {
                Start::Earliest
            } else {
                Start::Latest
            },
            max_wait_ms: args.max_wait_ms,
            timeout,
            events: events.clone(),
        };
        readers.spawn(reader.run());
    }
    drop(events);

    while let Some(event) = received.recv().await {
        match event {
            Event::Message { partition, message } => {
                writeln!(out, "{}", format.line(partition, &message))?;
                out.flush()?;
                summary.messages += 1;
                if args.max_messages == Some(summary.messages) {
                    break;
                }
            }
            Event::Warning(text) => writeln!(err, "warning: {text}")?,
            Event::Failed(text) => {
                writeln!(err, "{text}")?;
                summary.failed_partitions += 1;
            }
        }
    }
    Ok(summary)
}

/// The partition ids to read, sorted: all of `topic`'s, or just `only`.
async fn partitions_to_read(
    admin: &Admin,
    topic: &str,
    only: Option<i32>,
) -> Result<Vec<i32>, CliError> {
    let metadata = admin.metadata(&[topic.to_owned()]).await?;
    let mut ids: Vec<i32> = metadata
        .topics
        .iter()
        .find(|t| t.name == topic)
        .ok_or_else(|| CliError::UnknownTopic(topic.to_owned()))?
        .partitions
        .iter()
        .map(|p| p.id)
        .filter(|id| only.is_none_or(|wanted| wanted == *id))
        .collect();
    ids.sort_unstable();
    match (only, ids.is_empty()) {
        (Some(partition), true) => Err(CliError::UnknownPartition {
            topic: topic.to_owned(),
            partition,
        }),
        _ => Ok(ids),
    }
}

/// Where a [`PartitionReader`] starts, and starts again after its offset
/// falls out of range (D8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// The first offset still on disk.
    Earliest,
    /// The log end: only messages produced from now on.
    Latest,
    /// Up to this many messages before the log end, then everything new.
    Recent(u64),
}

impl Start {
    /// Where this start lands, given the partition's earliest and latest
    /// (log end) offsets.
    pub fn offset(self, earliest: i64, latest: i64) -> i64 {
        match self {
            Self::Earliest => earliest,
            Self::Latest => latest,
            Self::Recent(n) => {
                let back = i64::try_from(n).unwrap_or(i64::MAX);
                latest.saturating_sub(back).max(earliest)
            }
        }
    }

    /// How a warning names this start.
    fn describe(self) -> String {
        match self {
            Self::Earliest => "the earliest offset".into(),
            Self::Latest => "the latest offset".into(),
            Self::Recent(n) => format!("the last {n} messages"),
        }
    }
}

/// What a [`PartitionReader`] sends to its listener.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// A message read from `partition`, in offset order.
    Message {
        /// The partition it came from.
        partition: i32,
        /// The message, CRC checked (D2).
        message: Message,
    },
    /// A problem the reader is retrying; each is sent once until it clears.
    Warning(String),
    /// The reader stopped for good.
    Failed(String),
}

/// Why one read step failed.
enum Problem {
    /// Reconnect (refreshing the leader) after a back-off.
    Retry(String),
    /// Stop reading this partition.
    Fatal(String),
}

/// Reads one partition in a loop on its own connection (D5), with
/// long-poll Fetches, and sends every message to `events`.
///
/// It finds the partition's leader through Metadata, reconnects (refreshing
/// the leader) with growing back-off after any retriable problem, and drops a
/// partial last message (D5). It stops when `events` is closed or on a
/// corrupt message.
#[derive(Debug, Clone)]
pub struct PartitionReader {
    /// Used for Metadata lookups of the partition's leader.
    pub admin: Admin,
    /// Sent in every request header.
    pub client_id: String,
    /// Topic to read.
    pub topic: String,
    /// Partition to read.
    pub partition: i32,
    /// Where to start.
    pub start: Start,
    /// How long the broker may hold each Fetch (long-poll).
    pub max_wait_ms: u32,
    /// Time limit for a connect or a request, on top of `max_wait_ms`.
    pub timeout: Duration,
    /// Where messages, warnings and the final failure go.
    pub events: mpsc::Sender<Event>,
}

impl PartitionReader {
    /// Reads until the listener drops its receiver or a fatal error. Retriable
    /// problems are reported once each, then retried with growing back-off.
    pub async fn run(self) {
        let mut conn = None;
        let mut next = None;
        let mut backoff = FIRST_BACKOFF;
        let mut last_warning: Option<String> = None;
        loop {
            match self.step(&mut conn, &mut next).await {
                Ok(None) => return,
                Ok(Some(printed)) => {
                    backoff = FIRST_BACKOFF;
                    last_warning = None;
                    if printed == 0 {
                        tokio::time::sleep(IDLE_PAUSE).await;
                    }
                }
                Err(Problem::Retry(text)) => {
                    conn = None;
                    if last_warning.as_ref() != Some(&text) {
                        if self
                            .events
                            .send(Event::Warning(text.clone()))
                            .await
                            .is_err()
                        {
                            return;
                        }
                        last_warning = Some(text);
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
                Err(Problem::Fatal(text)) => {
                    let _ = self.events.send(Event::Failed(text)).await;
                    return;
                }
            }
        }
    }

    /// One Fetch, connecting and finding the start offset first if needed.
    /// Returns how many messages were passed on, or `None` once the printer
    /// has stopped listening.
    async fn step(
        &self,
        conn: &mut Option<Connection>,
        next: &mut Option<i64>,
    ) -> Result<Option<usize>, Problem> {
        if self.events.is_closed() {
            return Ok(None);
        }
        let conn = match conn {
            Some(conn) => conn,
            None => conn.insert(self.connect().await?),
        };
        let offset = match *next {
            Some(offset) => offset,
            None => *next.insert(self.start_offset(conn).await?),
        };

        let request = Request::Fetch(FetchRequest {
            topic: self.topic.clone(),
            partition: self.partition,
            offset,
            max_bytes: FETCH_MAX_BYTES,
            max_wait_ms: i32::try_from(self.max_wait_ms).unwrap_or(i32::MAX),
            min_bytes: 1,
        });
        // The broker may hold the request for max_wait_ms before answering.
        let limit = self.timeout + Duration::from_millis(u64::from(self.max_wait_ms));
        let response = self.call(conn, &request, limit).await?;
        let Response::Fetch(fetched) = response else {
            return Err(self.retry("broker sent an unexpected response to Fetch"));
        };
        match fetched.error {
            ErrorCode::None => {}
            ErrorCode::OffsetOutOfRange => {
                // The log is shorter than our position, e.g. after a broker
                // lost its data: start over from the reset point (D8).
                *next = None;
                return Err(self.retry(&format!(
                    "offset {offset} is out of range, starting again from {}",
                    self.start.describe()
                )));
            }
            code => {
                return Err(self.retry(&format!(
                    "Fetch failed: broker error {} ({code:?})",
                    code.code()
                )));
            }
        }

        // Drops a partial last message (D5) and checks every CRC (D2).
        let messages = decode_message_set(fetched.message_set).map_err(|e| {
            Problem::Fatal(format!(
                "{}/{}: bad message at or after offset {offset}: {e}",
                self.topic, self.partition
            ))
        })?;
        let mut printed = 0;
        for message in messages.into_iter().filter(|m| m.offset >= offset) {
            let following = message.offset + 1;
            let event = Event::Message {
                partition: self.partition,
                message,
            };
            if self.events.send(event).await.is_err() {
                return Ok(None);
            }
            *next = Some(following);
            printed += 1;
        }
        Ok(Some(printed))
    }

    /// Connects to the partition's current leader.
    async fn connect(&self) -> Result<Connection, Problem> {
        let metadata = self
            .admin
            .metadata(std::slice::from_ref(&self.topic))
            .await
            .map_err(|e| self.retry(&e.to_string()))?;
        let leader = metadata
            .leader_of(&self.topic, self.partition)
            .ok_or_else(|| self.retry("no leader right now"))?;
        let addr = format!("{}:{}", leader.host, leader.port);
        match tokio::time::timeout(self.timeout, Connection::connect(&addr, &self.client_id)).await
        {
            Ok(Ok(conn)) => Ok(conn),
            Ok(Err(e)) => Err(self.retry(&format!("cannot connect to {addr}: {e}"))),
            Err(_) => Err(self.retry(&format!("timed out connecting to {addr}"))),
        }
    }

    /// The offset [`Self::start`] asks for, from ListOffsets.
    async fn start_offset(&self, conn: &mut Connection) -> Result<i64, Problem> {
        let earliest = match self.start {
            Start::Latest => 0,
            _ => self.list_offset(conn, ListOffsetsRequest::EARLIEST).await?,
        };
        let latest = match self.start {
            Start::Earliest => 0,
            _ => self.list_offset(conn, ListOffsetsRequest::LATEST).await?,
        };
        Ok(self.start.offset(earliest, latest))
    }

    /// One ListOffsets lookup (`time` is EARLIEST or LATEST).
    async fn list_offset(&self, conn: &mut Connection, time: i64) -> Result<i64, Problem> {
        let request = Request::ListOffsets(ListOffsetsRequest {
            topic: self.topic.clone(),
            partition: self.partition,
            time,
        });
        match self.call(conn, &request, self.timeout).await? {
            Response::ListOffsets(r) if r.error.is_ok() => Ok(r.offset),
            Response::ListOffsets(r) => Err(self.retry(&format!(
                "ListOffsets failed: broker error {} ({:?})",
                r.error.code(),
                r.error
            ))),
            _ => Err(self.retry("broker sent an unexpected response to ListOffsets")),
        }
    }

    /// One request with a time limit.
    async fn call(
        &self,
        conn: &mut Connection,
        request: &Request,
        limit: Duration,
    ) -> Result<Response, Problem> {
        match tokio::time::timeout(limit, conn.call(request)).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(e)) => Err(self.retry(&e.to_string())),
            Err(_) => Err(self.retry("timed out waiting for the broker")),
        }
    }

    /// A retriable problem, named with its topic and partition.
    fn retry(&self, text: &str) -> Problem {
        Problem::Retry(format!("{}/{}: {text}", self.topic, self.partition))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(offset: i64, key: Option<&'static str>, value: Option<&'static str>) -> Message {
        Message {
            offset,
            timestamp: 0,
            key: key.map(|k| Bytes::from_static(k.as_bytes())),
            value: value.map(|v| Bytes::from_static(v.as_bytes())),
        }
    }

    fn args(key_separator: Option<&str>, verbose: bool) -> ConsumeArgs {
        ConsumeArgs {
            topic: "chat".into(),
            partition: None,
            from_beginning: false,
            max_messages: None,
            max_wait_ms: 1_000,
            key_separator: key_separator.map(str::to_owned),
            verbose,
        }
    }

    #[test]
    fn start_offsets() {
        assert_eq!(Start::Earliest.offset(3, 10), 3);
        assert_eq!(Start::Latest.offset(3, 10), 10);
        assert_eq!(Start::Recent(4).offset(3, 10), 6);
        assert_eq!(Start::Recent(50).offset(3, 10), 3);
        assert_eq!(Start::Recent(u64::MAX).offset(0, 10), 0);
        assert_eq!(Start::Recent(0).offset(0, 10), 10);
    }

    #[test]
    fn format_follows_the_flags() {
        assert_eq!(Format::from_args(&args(None, false)), Format::Value);
        assert_eq!(Format::from_args(&args(None, true)), Format::Verbose);
        assert_eq!(
            Format::from_args(&args(Some(":"), false)),
            Format::KeyValue(":".into())
        );
    }

    #[test]
    fn lines_in_each_format() {
        let keyed = message(7, Some("room1"), Some("hello"));
        assert_eq!(Format::Value.line(2, &keyed), "hello");
        assert_eq!(Format::KeyValue(":".into()).line(2, &keyed), "room1:hello");
        assert_eq!(
            Format::Verbose.line(2, &keyed),
            "partition 2 offset 7 key room1: hello"
        );
        let bare = message(0, None, Some("hi"));
        assert_eq!(Format::Verbose.line(0, &bare), "partition 0 offset 0: hi");
        assert_eq!(Format::KeyValue(":".into()).line(0, &bare), ":hi");
    }

    #[test]
    fn null_and_non_utf8_values_still_print() {
        assert_eq!(Format::Value.line(0, &message(0, None, None)), "");
        let odd = Message {
            offset: 0,
            timestamp: 0,
            key: None,
            value: Some(Bytes::from_static(&[b'a', 0xff])),
        };
        assert_eq!(Format::Value.line(0, &odd), "a\u{fffd}");
    }

    #[tokio::test]
    async fn zero_messages_returns_without_contacting_brokers() {
        let admin = Admin::new(vec![], "t".into(), Duration::from_millis(10));
        let mut a = args(None, false);
        a.max_messages = Some(0);
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let summary = run(
            &admin,
            "t",
            Duration::from_millis(10),
            &a,
            &mut out,
            &mut err,
        )
        .await
        .unwrap();
        assert_eq!(summary.messages, 0);
        assert!(out.is_empty());
    }
}
