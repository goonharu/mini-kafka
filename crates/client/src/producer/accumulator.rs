//! Per-partition batches waiting to be sent (client contract section 7).
//!
//! Records are encoded straight into their partition's open message set, so
//! sending needs no second copy. A batch is ready once it is full, once its
//! oldest record has waited `linger`, or when the caller forces a drain
//! (flush, shutdown). Generic over the per-record reply handle `R`, so the
//! batching rules can be tested without channels.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use bytes::BytesMut;
use mk_protocol::{EncodeError, Message};
use tokio::time::Instant;

/// One partition of one topic.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct TopicPartition {
    pub(crate) topic: String,
    pub(crate) partition: i32,
}

/// Records for one partition, already encoded as a message set.
#[derive(Debug)]
pub(crate) struct Batch<R> {
    /// The encoded messages, every offset 0.
    pub(crate) set: BytesMut,
    /// One reply handle per message, in order.
    pub(crate) replies: Vec<R>,
    created: Instant,
}

impl<R> Batch<R> {
    fn new(now: Instant) -> Self {
        Self {
            set: BytesMut::new(),
            replies: Vec::new(),
            created: now,
        }
    }
}

/// All batches not yet sent, in per-partition order.
#[derive(Debug)]
pub(crate) struct Accumulator<R> {
    batch_bytes: usize,
    linger: Duration,
    // BTreeMap: partitions drain in a stable order, which keeps tests exact.
    queues: BTreeMap<TopicPartition, VecDeque<Batch<R>>>,
}

impl<R> Accumulator<R> {
    pub(crate) fn new(batch_bytes: usize, linger: Duration) -> Self {
        Self {
            batch_bytes,
            linger,
            queues: BTreeMap::new(),
        }
    }

    /// Encodes `message` into the open batch of `tp`, or into a new batch if
    /// it would push the open one past `batch_bytes`. A message bigger than
    /// `batch_bytes` gets a batch of its own.
    ///
    /// On an encode error nothing is added and `reply` is handed back.
    pub(crate) fn append(
        &mut self,
        tp: TopicPartition,
        message: &Message,
        reply: R,
        now: Instant,
    ) -> Result<(), (EncodeError, R)> {
        let len = message.encoded_len();
        let queue = self.queues.entry(tp).or_default();
        let fits = queue
            .back()
            .is_some_and(|open| open.set.len() + len <= self.batch_bytes);
        let mut batch =
            if fits { queue.pop_back() } else { None }.unwrap_or_else(|| Batch::new(now));
        let result = message.encode(&mut batch.set);
        match result {
            Ok(()) => batch.replies.push(reply),
            Err(e) => {
                if !batch.replies.is_empty() {
                    queue.push_back(batch);
                }
                return Err((e, reply));
            }
        }
        queue.push_back(batch);
        Ok(())
    }

    /// When the next batch becomes ready, if any batch is waiting. A time in
    /// the past means a batch is ready now.
    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        self.queues
            .values()
            .filter_map(|queue| {
                let front = queue.front()?;
                if queue.len() > 1 || front.set.len() >= self.batch_bytes {
                    Some(front.created)
                } else {
                    Some(front.created + self.linger)
                }
            })
            .min()
    }

    /// Removes and returns every ready batch (every batch if `force`), each
    /// partition's batches in the order they were filled.
    pub(crate) fn drain_ready(
        &mut self,
        now: Instant,
        force: bool,
    ) -> Vec<(TopicPartition, Batch<R>)> {
        let mut ready = Vec::new();
        for (tp, queue) in &mut self.queues {
            while let Some(front) = queue.front() {
                let is_ready = force
                    || queue.len() > 1
                    || front.set.len() >= self.batch_bytes
                    || front.created + self.linger <= now;
                if !is_ready {
                    break;
                }
                if let Some(batch) = queue.pop_front() {
                    ready.push((tp.clone(), batch));
                }
            }
        }
        self.queues.retain(|_, queue| !queue.is_empty());
        ready
    }

    /// Whether no record is waiting.
    pub(crate) fn is_empty(&self) -> bool {
        self.queues.values().all(VecDeque::is_empty)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn tp(partition: i32) -> TopicPartition {
        TopicPartition {
            topic: "chat".to_owned(),
            partition,
        }
    }

    fn message(value: &'static [u8]) -> Message {
        Message {
            offset: 0,
            timestamp: 0,
            key: None,
            value: Some(Bytes::from_static(value)),
        }
    }

    /// Size of one encoded `message(b"x")`.
    fn one() -> usize {
        message(b"x").encoded_len()
    }

    #[test]
    fn appends_share_a_batch_until_it_is_full() {
        let now = Instant::now();
        let mut acc = Accumulator::new(3 * one(), Duration::from_secs(60));
        for id in 0..4 {
            acc.append(tp(0), &message(b"x"), id, now).unwrap();
        }
        // The first three fill a batch, so it is ready; the fourth waits.
        let ready = acc.drain_ready(now, false);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].1.replies, [0, 1, 2]);
        assert_eq!(ready[0].1.set.len(), 3 * one());
        assert!(!acc.is_empty());
        let rest = acc.drain_ready(now, true);
        assert_eq!(rest[0].1.replies, [3]);
        assert!(acc.is_empty());
    }

    #[test]
    fn oversized_message_gets_its_own_batch() {
        let now = Instant::now();
        let mut acc = Accumulator::new(one(), Duration::from_secs(60));
        acc.append(tp(0), &message(b"x"), 0, now).unwrap();
        acc.append(tp(0), &message(b"much bigger"), 1, now).unwrap();
        acc.append(tp(0), &message(b"x"), 2, now).unwrap();
        let batches: Vec<Vec<i32>> = acc
            .drain_ready(now, true)
            .into_iter()
            .map(|(_, b)| b.replies)
            .collect();
        assert_eq!(batches, [vec![0], vec![1], vec![2]]);
    }

    #[test]
    fn batch_waits_for_linger_then_is_ready() {
        let start = Instant::now();
        let linger = Duration::from_millis(5);
        let mut acc = Accumulator::new(1 << 20, linger);
        acc.append(tp(0), &message(b"x"), 0, start).unwrap();
        assert_eq!(acc.next_deadline(), Some(start + linger));
        assert!(acc.drain_ready(start, false).is_empty());
        assert_eq!(acc.drain_ready(start + linger, false).len(), 1);
        assert_eq!(acc.next_deadline(), None);
    }

    #[test]
    fn deadline_is_now_when_a_batch_is_sealed() {
        let start = Instant::now();
        let mut acc = Accumulator::new(one(), Duration::from_secs(60));
        acc.append(tp(0), &message(b"x"), 0, start).unwrap();
        // Full already: ready at its creation time, not after linger.
        assert_eq!(acc.next_deadline(), Some(start));
    }

    #[test]
    fn partitions_batch_separately_and_drain_in_order() {
        let now = Instant::now();
        let mut acc = Accumulator::new(1 << 20, Duration::ZERO);
        acc.append(tp(1), &message(b"a"), 10, now).unwrap();
        acc.append(tp(0), &message(b"b"), 20, now).unwrap();
        acc.append(tp(1), &message(b"c"), 11, now).unwrap();
        let ready = acc.drain_ready(now, false);
        let got: Vec<(i32, Vec<i32>)> = ready
            .into_iter()
            .map(|(tp, b)| (tp.partition, b.replies))
            .collect();
        assert_eq!(got, [(0, vec![20]), (1, vec![10, 11])]);
    }

    #[test]
    fn batch_bytes_decode_back_to_the_messages() {
        let now = Instant::now();
        let mut acc = Accumulator::new(1 << 20, Duration::ZERO);
        acc.append(tp(0), &message(b"one"), (), now).unwrap();
        acc.append(tp(0), &message(b"two"), (), now).unwrap();
        let (_, batch) = acc.drain_ready(now, true).pop().unwrap();
        let decoded = mk_protocol::decode_message_set(batch.set.freeze()).unwrap();
        assert_eq!(decoded, [message(b"one"), message(b"two")]);
    }

    #[test]
    fn empty_accumulator_has_nothing() {
        let mut acc: Accumulator<()> = Accumulator::new(10, Duration::ZERO);
        assert!(acc.is_empty());
        assert_eq!(acc.next_deadline(), None);
        assert!(acc.drain_ready(Instant::now(), true).is_empty());
    }
}
