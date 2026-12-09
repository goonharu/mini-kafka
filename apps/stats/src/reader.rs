//! One owned partition read in a loop on its own connection (D5).
//!
//! Adapted from `PartitionReader` in `crates/cli/src/consume.rs` (#20): it
//! starts at the committed offset (or the earliest offset when nothing was
//! committed, D14 / etcd-keys.md §8), finds the leader with [`Cluster`], and
//! passes whole Fetch results on instead of printing them.

use std::time::Duration;

use mk_client::{Cluster, Connection};
use mk_protocol::{
    ErrorCode, FetchRequest, ListOffsetsRequest, Message, Request, Response, decode_message_set,
};
use tokio::sync::mpsc;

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

/// How readers reach the brokers.
#[derive(Debug, Clone)]
pub struct FetchSettings {
    /// Broker addresses to bootstrap metadata from.
    pub bootstrap: Vec<String>,
    /// Client id in every request header.
    pub client_id: String,
    /// Limit on each connect and request, on top of `max_wait_ms` for a Fetch.
    pub timeout: Duration,
    /// How long the broker may hold a Fetch with no new messages (long-poll).
    pub max_wait_ms: i32,
}

/// What a reader tells the app.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// One Fetch: its messages (maybe none), the next offset to read after
    /// them, and the partition's high watermark.
    Fetched {
        /// The topic.
        topic: String,
        /// The partition.
        partition: i32,
        /// The messages at or after the asked offset, in order.
        messages: Vec<Message>,
        /// The next offset to read (D3).
        next: i64,
        /// The high watermark the broker reported.
        high_watermark: i64,
    },
    /// A problem the reader is retrying.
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

/// Reads one partition until the app stops listening or a fatal error.
#[derive(Debug)]
pub struct PartitionReader {
    settings: FetchSettings,
    cluster: Cluster,
    topic: String,
    partition: i32,
    start: Option<i64>,
    events: mpsc::Sender<Event>,
}

impl PartitionReader {
    /// A reader of `topic`/`partition` from `start` (the committed offset), or
    /// from the earliest offset if `start` is `None`.
    pub fn new(
        settings: FetchSettings,
        topic: String,
        partition: i32,
        start: Option<i64>,
        events: mpsc::Sender<Event>,
    ) -> Self {
        let cluster = Cluster::new(
            settings.bootstrap.clone(),
            settings.client_id.clone(),
            settings.timeout,
        );
        Self {
            settings,
            cluster,
            topic,
            partition,
            start,
            events,
        }
    }

    /// Reads until the receiver is dropped or a fatal error. Retriable
    /// problems are reported once each, then retried with growing back-off.
    pub async fn run(mut self) {
        let mut conn = None;
        let mut next = self.start;
        let mut backoff = FIRST_BACKOFF;
        let mut last_warning: Option<String> = None;
        loop {
            match self.step(&mut conn, &mut next).await {
                Ok(None) => return,
                Ok(Some(read)) => {
                    backoff = FIRST_BACKOFF;
                    last_warning = None;
                    if read == 0 {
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
    /// Returns how many messages were passed on, or `None` once the app has
    /// stopped listening.
    async fn step(
        &mut self,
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
            None => *next.insert(self.earliest_offset(conn).await?),
        };

        let request = Request::Fetch(FetchRequest {
            topic: self.topic.clone(),
            partition: self.partition,
            offset,
            max_bytes: FETCH_MAX_BYTES,
            max_wait_ms: self.settings.max_wait_ms,
            min_bytes: 1,
        });
        // The broker may hold the request for max_wait_ms before answering.
        let wait = Duration::from_millis(u64::try_from(self.settings.max_wait_ms).unwrap_or(0));
        let response = self
            .call(conn, &request, self.settings.timeout + wait)
            .await?;
        let Response::Fetch(fetched) = response else {
            return Err(self.retry("broker sent an unexpected response to Fetch"));
        };
        match fetched.error {
            ErrorCode::None => {}
            ErrorCode::OffsetOutOfRange => {
                // The log is shorter than the committed offset, e.g. after a
                // broker lost its data: start over from the earliest (D8).
                *next = None;
                return Err(self.retry(&format!(
                    "offset {offset} is out of range, starting again from the earliest offset"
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
        let messages: Vec<Message> = decode_message_set(fetched.message_set)
            .map_err(|e| {
                Problem::Fatal(format!(
                    "{}/{}: bad message at or after offset {offset}: {e}",
                    self.topic, self.partition
                ))
            })?
            .into_iter()
            .filter(|m| m.offset >= offset)
            .collect();
        let following = messages.last().map_or(offset, |m| m.offset + 1);
        let read = messages.len();
        let event = Event::Fetched {
            topic: self.topic.clone(),
            partition: self.partition,
            messages,
            next: following,
            high_watermark: fetched.high_watermark,
        };
        if self.events.send(event).await.is_err() {
            return Ok(None);
        }
        *next = Some(following);
        Ok(Some(read))
    }

    /// Connects to the partition's current leader, refreshing metadata first.
    async fn connect(&mut self) -> Result<Connection, Problem> {
        let topics = [self.topic.clone()];
        if let Err(e) = self.cluster.refresh(&topics).await {
            return Err(self.retry(&e.to_string()));
        }
        let leader = match self.cluster.leader(&self.topic, self.partition) {
            Ok(id) => id,
            Err(e) => return Err(self.retry(&format!("no leader right now: {e}"))),
        };
        let Some(addr) = self.cluster.broker_address(leader) else {
            return Err(self.retry("the leader is not in the broker list"));
        };
        let connect = Connection::connect(&addr, &self.settings.client_id);
        match tokio::time::timeout(self.settings.timeout, connect).await {
            Ok(Ok(conn)) => Ok(conn),
            Ok(Err(e)) => Err(self.retry(&format!("cannot connect to {addr}: {e}"))),
            Err(_) => Err(self.retry(&format!("timed out connecting to {addr}"))),
        }
    }

    /// The earliest offset from ListOffsets (reset policy `Earliest`, D14).
    async fn earliest_offset(&self, conn: &mut Connection) -> Result<i64, Problem> {
        let request = Request::ListOffsets(ListOffsetsRequest {
            topic: self.topic.clone(),
            partition: self.partition,
            time: ListOffsetsRequest::EARLIEST,
        });
        match self.call(conn, &request, self.settings.timeout).await? {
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
