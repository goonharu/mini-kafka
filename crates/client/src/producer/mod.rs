//! Producer: batches records per partition and sends them to partition
//! leaders, at least once (client contract sections 5–11).
//!
//! ```no_run
//! # async fn demo() -> Result<(), mk_client::ClientError> {
//! use mk_client::{Producer, ProducerConfig, Record};
//!
//! let producer = Producer::connect(ProducerConfig {
//!     bootstrap: vec!["localhost:9092".into()],
//!     ..Default::default()
//! })
//! .await?;
//! // Queue: returns once the record is in the producer's queue.
//! let delivery = producer.send(Record::new("chat", "hi").with_key("room-1")).await?;
//! // Ack: resolves once the broker has appended it.
//! let meta = delivery.await?;
//! println!("partition {} offset {}", meta.partition, meta.offset);
//! # Ok(())
//! # }
//! ```

mod accumulator;
mod partitioner;
mod sender;

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use mk_protocol::MAX_FRAME_LEN;
use tokio::sync::{mpsc, oneshot};

use crate::error::ClientError;
use crate::metadata::Cluster;
use accumulator::Accumulator;
use sender::{Command, Sender, Settings};

/// Largest message set a Produce request may carry: the frame limit minus
/// room for the largest possible header, client id and topic name.
const MAX_SET_BYTES: usize = MAX_FRAME_LEN - 2 * u16::MAX as usize - 64;

/// Producer settings (client contract section 11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerConfig {
    /// `host:port` addresses to fetch metadata from. Required.
    pub bootstrap: Vec<String>,
    /// Sent in every request header, for broker logs.
    pub client_id: String,
    /// Send a partition's batch once it is this many bytes.
    pub batch_bytes: usize,
    /// Longest a record waits for its batch to fill.
    pub linger: Duration,
    /// Largest single message, measured whole including its 12-byte header
    /// (D6). A bigger record fails with [`ClientError::RecordTooLarge`]
    /// before anything is sent. Set it to the brokers' `max_message_bytes`;
    /// it is capped at `max_request_bytes`, since a message must fit one request.
    pub max_message_bytes: usize,
    /// Largest message set in one Produce request. Capped below the
    /// protocol's 16 MiB frame limit.
    pub max_request_bytes: usize,
    /// Resends of a batch after a retriable error.
    pub retries: u32,
    /// Wait before each resend.
    pub retry_backoff: Duration,
    /// Longest wait for one response (and for one connect).
    pub request_timeout: Duration,
    /// Records queued before [`Producer::send`] waits.
    pub queue_capacity: usize,
}

impl Default for ProducerConfig {
    fn default() -> Self {
        Self {
            bootstrap: Vec::new(),
            client_id: "mk-producer".to_owned(),
            batch_bytes: 16 * 1024,
            linger: Duration::from_millis(5),
            max_message_bytes: 1024 * 1024,
            max_request_bytes: 1024 * 1024,
            retries: 5,
            retry_backoff: Duration::from_millis(100),
            request_timeout: Duration::from_secs(30),
            queue_capacity: 10_000,
        }
    }
}

/// A record to produce.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// Topic to append to.
    pub topic: String,
    /// Partition to append to; `None` lets the producer choose (key hash,
    /// else round-robin).
    pub partition: Option<i32>,
    /// Optional key; records with the same key go to the same partition.
    pub key: Option<Bytes>,
    /// Payload; `None` is a null value.
    pub value: Option<Bytes>,
    /// Milliseconds since the Unix epoch; `None` means "now".
    pub timestamp: Option<i64>,
}

impl Record {
    /// A record with a value and nothing else set.
    pub fn new(topic: impl Into<String>, value: impl Into<Bytes>) -> Self {
        Self {
            topic: topic.into(),
            partition: None,
            key: None,
            value: Some(value.into()),
            timestamp: None,
        }
    }

    /// Sets the key.
    pub fn with_key(mut self, key: impl Into<Bytes>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Sends to this partition instead of letting the producer choose.
    pub fn with_partition(mut self, partition: i32) -> Self {
        self.partition = Some(partition);
        self
    }

    /// Sets the timestamp (ms since the Unix epoch).
    pub fn with_timestamp(mut self, timestamp: i64) -> Self {
        self.timestamp = Some(timestamp);
        self
    }
}

/// Where an acked record was stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordMetadata {
    /// Topic of the record.
    pub topic: String,
    /// Partition it was appended to.
    pub partition: i32,
    /// Its offset in that partition.
    pub offset: i64,
}

/// The outcome of one queued record; await it to learn where the record was
/// stored, or why it was not.
#[derive(Debug)]
pub struct Delivery {
    outcome: oneshot::Receiver<Result<RecordMetadata, ClientError>>,
}

impl Future for Delivery {
    type Output = Result<RecordMetadata, ClientError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.outcome)
            .poll(cx)
            .map(|received| received.unwrap_or(Err(ClientError::Closed)))
    }
}

/// A handle to a producer's background task. Cheap to clone; when the last
/// handle is dropped, the task sends what is still queued and stops.
#[derive(Debug, Clone)]
pub struct Producer {
    commands: mpsc::Sender<Command>,
}

impl Producer {
    /// Fetches metadata from the bootstrap list, then starts the background
    /// task. Fails with [`ClientError::NoBrokerAvailable`] if no bootstrap
    /// broker answers. Must be called inside a tokio runtime.
    pub async fn connect(config: ProducerConfig) -> Result<Self, ClientError> {
        if config.bootstrap.is_empty() {
            return Err(ClientError::NoBrokerAvailable);
        }
        let mut cluster = Cluster::new(config.bootstrap, config.client_id, config.request_timeout);
        cluster.refresh(&[]).await?;

        let max_request_bytes = config.max_request_bytes.min(MAX_SET_BYTES);
        let max_message_bytes = config.max_message_bytes.min(max_request_bytes);
        let batch_bytes = config.batch_bytes.min(max_request_bytes);
        let queue_capacity = config.queue_capacity.max(1);
        let settings = Settings {
            max_message_bytes,
            retries: config.retries,
            retry_backoff: config.retry_backoff,
            request_timeout: config.request_timeout,
            drain_limit: queue_capacity,
        };
        let (commands, receiver) = mpsc::channel(queue_capacity);
        let sender = Sender::new(
            cluster,
            Accumulator::new(batch_bytes, config.linger),
            settings,
        );
        tokio::spawn(sender.run(receiver));
        Ok(Self { commands })
    }

    /// Queues `record`, waiting only while the queue is full. The returned
    /// [`Delivery`] resolves once the broker has acked or the record failed.
    pub async fn send(&self, record: Record) -> Result<Delivery, ClientError> {
        let (reply, outcome) = oneshot::channel();
        self.commands
            .send(Command::Send { record, reply })
            .await
            .map_err(|_| ClientError::Closed)?;
        Ok(Delivery { outcome })
    }

    /// Waits until every record queued before this call has been acked or
    /// has failed.
    pub async fn flush(&self) -> Result<(), ClientError> {
        let (reply, done) = oneshot::channel();
        self.commands
            .send(Command::Flush { reply })
            .await
            .map_err(|_| ClientError::Closed)?;
        done.await.map_err(|_| ClientError::Closed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_contract() {
        let c = ProducerConfig::default();
        assert_eq!(c.client_id, "mk-producer");
        assert_eq!(c.batch_bytes, 16 * 1024);
        assert_eq!(c.linger, Duration::from_millis(5));
        assert_eq!(c.max_message_bytes, 1024 * 1024);
        assert_eq!(c.max_request_bytes, 1024 * 1024);
        assert_eq!(c.retries, 5);
        assert_eq!(c.retry_backoff, Duration::from_millis(100));
        assert_eq!(c.request_timeout, Duration::from_secs(30));
        assert_eq!(c.queue_capacity, 10_000);
        assert!(c.bootstrap.is_empty());
    }

    #[test]
    fn set_limit_leaves_room_for_headers() {
        const { assert!(MAX_SET_BYTES < MAX_FRAME_LEN) };
        const { assert!(MAX_SET_BYTES > 15 * 1024 * 1024) };
    }

    #[test]
    fn record_builders() {
        let r = Record::new("chat", "hi")
            .with_key("room")
            .with_partition(2)
            .with_timestamp(7);
        assert_eq!(r.topic, "chat");
        assert_eq!(r.value.as_deref(), Some(&b"hi"[..]));
        assert_eq!(r.key.as_deref(), Some(&b"room"[..]));
        assert_eq!(r.partition, Some(2));
        assert_eq!(r.timestamp, Some(7));
        assert_eq!(Record::new("t", vec![1u8]).key, None);
    }

    #[tokio::test]
    async fn delivery_reports_closed_when_the_task_is_gone() {
        let (reply, outcome) = oneshot::channel();
        drop(reply);
        assert!(matches!(
            Delivery { outcome }.await,
            Err(ClientError::Closed)
        ));
    }

    #[tokio::test]
    async fn connect_needs_a_bootstrap_list() {
        assert!(matches!(
            Producer::connect(ProducerConfig::default()).await,
            Err(ClientError::NoBrokerAvailable)
        ));
    }

    #[tokio::test]
    async fn send_and_flush_fail_once_closed() {
        let (commands, receiver) = mpsc::channel(1);
        drop(receiver);
        let producer = Producer { commands };
        assert!(matches!(
            producer.send(Record::new("t", "v")).await,
            Err(ClientError::Closed)
        ));
        assert!(matches!(producer.flush().await, Err(ClientError::Closed)));
    }
}
