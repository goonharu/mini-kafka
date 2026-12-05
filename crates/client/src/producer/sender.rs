//! The producer's background task (client contract sections 7, 8 and 10).
//!
//! It takes queued records, batches them per partition, and sends ready
//! batches one request at a time. With only one request in flight in total,
//! a retry always goes out before anything newer for the same partition, so
//! order within a partition holds even across retries.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mk_protocol::{Message, ProduceRequest, Request, Response};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep, sleep_until, timeout};

use super::accumulator::{Accumulator, Batch, TopicPartition};
use super::cluster::Cluster;
use super::error::ProducerError;
use super::partitioner::Partitioner;
use super::{Record, RecordMetadata};

/// Where a record's outcome goes.
pub(crate) type Reply = oneshot::Sender<Result<RecordMetadata, ProducerError>>;

/// A message from a `Producer` handle to the task.
#[derive(Debug)]
pub(crate) enum Command {
    /// Queue a record.
    Send { record: Record, reply: Reply },
    /// Send everything queued so far, then answer.
    Flush { reply: oneshot::Sender<()> },
}

/// Settings the task needs, already clamped by `Producer::connect`.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub(crate) max_request_bytes: usize,
    pub(crate) retries: u32,
    pub(crate) retry_backoff: Duration,
    pub(crate) request_timeout: Duration,
    pub(crate) drain_limit: usize,
}

/// State of the background task.
pub(crate) struct Sender {
    cluster: Cluster,
    accumulator: Accumulator<Reply>,
    partitioner: Partitioner,
    settings: Settings,
    flush_waiters: Vec<oneshot::Sender<()>>,
}

/// Current time in ms since the Unix epoch (0 if the clock is before it).
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

impl Sender {
    pub(crate) fn new(
        cluster: Cluster,
        accumulator: Accumulator<Reply>,
        settings: Settings,
    ) -> Self {
        Self {
            cluster,
            accumulator,
            partitioner: Partitioner::default(),
            settings,
            flush_waiters: Vec::new(),
        }
    }

    /// Runs until every `Producer` handle is dropped and every queued record
    /// has been sent or failed.
    pub(crate) async fn run(mut self, mut commands: mpsc::Receiver<Command>) {
        let mut open = true;
        loop {
            if open && self.flush_waiters.is_empty() {
                let deadline = self.accumulator.next_deadline();
                tokio::select! {
                    command = commands.recv() => match command {
                        Some(command) => self.handle(command).await,
                        None => open = false,
                    },
                    () = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {}
                }
                // Take what else is already queued, so it joins the same batches.
                for _ in 0..self.settings.drain_limit {
                    match commands.try_recv() {
                        Ok(command) => self.handle(command).await,
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => {
                            open = false;
                            break;
                        }
                    }
                }
            }

            let force = !open || !self.flush_waiters.is_empty();
            for (tp, batch) in self.accumulator.drain_ready(Instant::now(), force) {
                self.send_batch(tp, batch).await;
            }

            if self.accumulator.is_empty() {
                for waiter in self.flush_waiters.drain(..) {
                    // The flusher may have given up waiting; nothing to do then.
                    let _ = waiter.send(());
                }
                if !open {
                    return;
                }
            }
        }
    }

    async fn handle(&mut self, command: Command) {
        match command {
            Command::Flush { reply } => self.flush_waiters.push(reply),
            Command::Send { record, reply } => {
                if let Err((e, reply)) = self.enqueue(record, reply).await {
                    let _ = reply.send(Err(e));
                }
            }
        }
    }

    /// Picks the record's partition and adds it to that partition's batch.
    async fn enqueue(
        &mut self,
        record: Record,
        reply: Reply,
    ) -> Result<(), (ProducerError, Reply)> {
        let tp = match self.resolve_partition(&record).await {
            Ok(tp) => tp,
            Err(e) => return Err((e, reply)),
        };
        let message = Message {
            offset: 0,
            timestamp: record.timestamp.unwrap_or_else(now_ms),
            key: record.key,
            value: record.value,
        };
        let size = message.encoded_len();
        let max = self.settings.max_request_bytes;
        if size > max {
            return Err((ProducerError::RecordTooLarge { size, max }, reply));
        }
        self.accumulator
            .append(tp, &message, reply, Instant::now())
            .map_err(|(e, reply)| (e.into(), reply))
    }

    /// Explicit partition, else key hash, else round-robin (contract §6).
    /// Refreshes metadata once for a topic not in the cache.
    async fn resolve_partition(
        &mut self,
        record: &Record,
    ) -> Result<TopicPartition, ProducerError> {
        let topic = &record.topic;
        if self.cluster.partitions(topic).is_none() {
            self.cluster.refresh(std::slice::from_ref(topic)).await?;
        }
        let partitions = self
            .cluster
            .partitions(topic)
            .filter(|parts| !parts.is_empty())
            .ok_or_else(|| ProducerError::UnknownTopic(topic.clone()))?;
        let partition = match record.partition {
            Some(p) if partitions.iter().any(|known| known.id == p) => p,
            Some(p) => {
                return Err(ProducerError::UnknownPartition {
                    topic: topic.clone(),
                    partition: p,
                });
            }
            None => {
                let index = self
                    .partitioner
                    .choose(topic, record.key.as_deref(), partitions.len())
                    .ok_or_else(|| ProducerError::UnknownTopic(topic.clone()))?;
                partitions[index].id
            }
        };
        Ok(TopicPartition {
            topic: topic.clone(),
            partition,
        })
    }

    /// Sends one batch, retrying retriable errors, then answers every record.
    async fn send_batch(&mut self, tp: TopicPartition, batch: Batch<Reply>) {
        let Batch { set, replies, .. } = batch;
        let request = Request::Produce(ProduceRequest {
            topic: tp.topic.clone(),
            partition: tp.partition,
            message_set: set,
        });
        let mut attempts = 0;
        let outcome = loop {
            match self.try_send(&tp, &request).await {
                Ok(base_offset) => break Ok(base_offset),
                Err(e) if e.is_retriable() && attempts < self.settings.retries => {
                    attempts += 1;
                    sleep(self.settings.retry_backoff).await;
                    // If this fails, the next attempt fails too and says why.
                    let _ = self.cluster.refresh(std::slice::from_ref(&tp.topic)).await;
                }
                Err(e) => break Err(e),
            }
        };
        match outcome {
            Ok(base_offset) => {
                for (offset, reply) in (base_offset..).zip(replies) {
                    let _ = reply.send(Ok(RecordMetadata {
                        topic: tp.topic.clone(),
                        partition: tp.partition,
                        offset,
                    }));
                }
            }
            Err(e) => {
                for reply in replies {
                    let _ = reply.send(Err(e.clone()));
                }
            }
        }
    }

    /// One attempt: send `request` to the partition's leader.
    async fn try_send(
        &mut self,
        tp: &TopicPartition,
        request: &Request,
    ) -> Result<i64, ProducerError> {
        let leader = self.cluster.leader(&tp.topic, tp.partition)?;
        let request_timeout = self.settings.request_timeout;
        let conn = self.cluster.connection(leader).await?;
        let response = timeout(request_timeout, conn.call(request))
            .await
            .unwrap_or(Err(ProducerError::Timeout));
        match response {
            Ok(Response::Produce(produce)) if produce.error.is_ok() => Ok(produce.base_offset),
            Ok(Response::Produce(produce)) => Err(ProducerError::Broker(produce.error)),
            Ok(_) => Err(ProducerError::UnexpectedResponse),
            Err(e) => {
                // A failed call leaves the connection in an unknown state.
                self.cluster.disconnect(leader);
                Err(e)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn now_ms_is_after_2025() {
        // 2025-01-01T00:00:00Z
        assert!(now_ms() > 1_735_689_600_000);
    }
}
