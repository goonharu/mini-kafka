//! Counts per room and per-partition positions, lag and commits. No I/O.

use std::collections::BTreeMap;
use std::fmt::Write;

use mk_client::group::{OwnedPartition, PartitionOffset};

/// The room a message with no key is counted under.
pub const NO_KEY: &str = "(no key)";

/// The room of a message: its key as text (bytes that are not UTF-8 are
/// replaced), or [`NO_KEY`].
pub fn room_of(key: Option<&[u8]>) -> String {
    key.map_or_else(
        || NO_KEY.to_owned(),
        |k| String::from_utf8_lossy(k).into_owned(),
    )
}

/// Where this member is in one owned partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    /// The next offset to read (D3), once known: the committed offset at
    /// assignment, then the last counted offset + 1.
    pub next: Option<i64>,
    /// The partition's high watermark from the last Fetch, if any yet.
    pub high_watermark: Option<i64>,
    /// The offset last committed by this member, or read at assignment.
    pub committed: Option<i64>,
}

impl Position {
    /// Messages not read yet: high watermark − next offset, at least 0.
    /// `None` until both are known.
    pub fn lag(&self) -> Option<i64> {
        Some((self.high_watermark? - self.next?).max(0))
    }
}

/// Message counts per room since this process started, and the positions of
/// the partitions owned now.
#[derive(Debug, Default)]
pub struct Tally {
    rooms: BTreeMap<String, u64>,
    positions: BTreeMap<(String, i32), Position>,
}

impl Tally {
    /// An empty tally.
    pub fn new() -> Self {
        Self::default()
    }

    /// Replaces the owned partitions after a rebalance; each starts at its
    /// committed offset. Room counts are kept.
    pub fn assign(&mut self, owned: &[OwnedPartition]) {
        self.positions = owned
            .iter()
            .map(|o| {
                let position = Position {
                    next: o.committed,
                    high_watermark: None,
                    committed: o.committed,
                };
                ((o.topic.clone(), o.partition), position)
            })
            .collect();
    }

    /// Records one Fetch of an owned partition: counts each message under its
    /// room and moves the position to `next`. A partition not owned (a reader
    /// stopped by a rebalance) is ignored.
    pub fn record<'a>(
        &mut self,
        topic: &str,
        partition: i32,
        keys: impl IntoIterator<Item = Option<&'a [u8]>>,
        next: i64,
        high_watermark: i64,
    ) {
        let Some(position) = self.positions.get_mut(&(topic.to_owned(), partition)) else {
            return;
        };
        position.next = Some(next);
        position.high_watermark = Some(high_watermark);
        for key in keys {
            *self.rooms.entry(room_of(key)).or_insert(0) += 1;
        }
    }

    /// The count of `room`.
    pub fn count(&self, room: &str) -> u64 {
        self.rooms.get(room).copied().unwrap_or(0)
    }

    /// The position in `topic`/`partition`, if owned.
    pub fn position(&self, topic: &str, partition: i32) -> Option<Position> {
        self.positions.get(&(topic.to_owned(), partition)).copied()
    }

    /// The offsets to commit: each owned partition whose next offset moved
    /// past what was committed.
    pub fn to_commit(&self) -> Vec<PartitionOffset> {
        self.positions
            .iter()
            .filter_map(|((topic, partition), p)| {
                let next = p.next?;
                (p.committed != Some(next)).then(|| PartitionOffset {
                    topic: topic.clone(),
                    partition: *partition,
                    next_offset: next,
                })
            })
            .collect()
    }

    /// Notes that `offsets` were committed.
    pub fn mark_committed(&mut self, offsets: &[PartitionOffset]) {
        for o in offsets {
            if let Some(p) = self.positions.get_mut(&(o.topic.clone(), o.partition)) {
                p.committed = Some(o.next_offset);
            }
        }
    }

    /// The counts per room, then each owned partition's position and lag.
    pub fn report(&self) -> String {
        let total: u64 = self.rooms.values().sum();
        let mut out = format!("rooms ({total} messages counted):\n");
        if self.rooms.is_empty() {
            out.push_str("  (none yet)\n");
        }
        let width = self.rooms.keys().map(String::len).max().unwrap_or(0);
        for (room, count) in &self.rooms {
            let _ = writeln!(out, "  {room:<width$}  {count}");
        }
        let _ = writeln!(out, "partitions ({} owned):", self.positions.len());
        for ((topic, partition), p) in &self.positions {
            let _ = writeln!(
                out,
                "  {topic}/{partition}  next {}  high watermark {}  lag {}",
                show(p.next),
                show(p.high_watermark),
                show(p.lag())
            );
        }
        out
    }
}

fn show(value: Option<i64>) -> String {
    value.map_or_else(|| "?".to_owned(), |v| v.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owned(topic: &str, partition: i32, committed: Option<i64>) -> OwnedPartition {
        OwnedPartition {
            topic: topic.to_owned(),
            partition,
            committed,
        }
    }

    fn keys<'a>(ks: &[Option<&'a str>]) -> Vec<Option<&'a [u8]>> {
        ks.iter().map(|k| k.map(str::as_bytes)).collect()
    }

    #[test]
    fn rooms_come_from_keys() {
        assert_eq!(room_of(Some(b"room1")), "room1");
        assert_eq!(room_of(None), NO_KEY);
        assert_eq!(room_of(Some(&[b'a', 0xff])), "a\u{fffd}");
    }

    #[test]
    fn lag_is_high_watermark_minus_next() {
        let p = |next, hw| Position {
            next,
            high_watermark: hw,
            committed: None,
        };
        assert_eq!(p(Some(3), Some(10)).lag(), Some(7));
        assert_eq!(p(Some(10), Some(10)).lag(), Some(0));
        assert_eq!(p(Some(12), Some(10)).lag(), Some(0));
        assert_eq!(p(None, Some(10)).lag(), None);
        assert_eq!(p(Some(3), None).lag(), None);
    }

    #[test]
    fn record_counts_rooms_and_moves_the_position() {
        let mut t = Tally::new();
        t.assign(&[owned("chat", 0, Some(5)), owned("chat", 1, None)]);
        t.record(
            "chat",
            0,
            keys(&[Some("r1"), Some("r2"), Some("r1")]),
            8,
            10,
        );
        t.record("chat", 1, keys(&[None]), 1, 1);
        assert_eq!(t.count("r1"), 2);
        assert_eq!(t.count("r2"), 1);
        assert_eq!(t.count(NO_KEY), 1);
        let p = t.position("chat", 0).unwrap();
        assert_eq!(
            (p.next, p.high_watermark, p.lag()),
            (Some(8), Some(10), Some(2))
        );
    }

    #[test]
    fn record_for_an_unowned_partition_is_ignored() {
        let mut t = Tally::new();
        t.assign(&[owned("chat", 0, None)]);
        t.record("chat", 3, keys(&[Some("r1")]), 1, 1);
        assert_eq!(t.count("r1"), 0);
        assert!(t.position("chat", 3).is_none());
    }

    #[test]
    fn assign_keeps_counts_and_replaces_positions() {
        let mut t = Tally::new();
        t.assign(&[owned("chat", 0, None)]);
        t.record("chat", 0, keys(&[Some("r1")]), 1, 1);
        t.assign(&[owned("chat", 1, Some(4))]);
        assert_eq!(t.count("r1"), 1);
        assert!(t.position("chat", 0).is_none());
        assert_eq!(t.position("chat", 1).unwrap().next, Some(4));
    }

    #[test]
    fn commit_only_what_moved_then_mark_it() {
        let mut t = Tally::new();
        t.assign(&[
            owned("chat", 0, Some(5)),
            owned("chat", 1, None),
            owned("chat", 2, Some(2)),
        ]);
        // Partition 0 unread, 1 never read, 2 moved.
        t.record("chat", 2, keys(&[Some("r")]), 3, 3);
        let offsets = t.to_commit();
        assert_eq!(
            offsets,
            vec![PartitionOffset {
                topic: "chat".into(),
                partition: 2,
                next_offset: 3
            }]
        );
        t.mark_committed(&offsets);
        assert!(t.to_commit().is_empty());
    }

    #[test]
    fn report_lists_rooms_and_partitions() {
        let mut t = Tally::new();
        assert!(t.report().contains("(none yet)"));
        t.assign(&[owned("chat", 0, None), owned("chat", 1, None)]);
        t.record("chat", 0, keys(&[Some("room1"), Some("room22")]), 2, 5);
        let r = t.report();
        assert!(r.contains("rooms (2 messages counted):"), "{r}");
        assert!(r.contains("  room1   1\n"), "{r}");
        assert!(r.contains("  room22  1\n"), "{r}");
        assert!(r.contains("partitions (2 owned):"), "{r}");
        assert!(r.contains("chat/0  next 2  high watermark 5  lag 3"), "{r}");
        assert!(r.contains("chat/1  next ?  high watermark ?  lag ?"), "{r}");
    }
}
