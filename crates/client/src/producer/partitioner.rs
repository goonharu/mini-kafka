//! Choosing a partition for a record (client contract section 6).
//!
//! Precedence: an explicit partition (handled by the caller), then the key
//! hash, then round-robin per topic.

use std::collections::HashMap;

/// Index of the partition for `key` among `count` partitions: CRC32 (IEEE)
/// of the key bytes, mod `count`. `None` if `count` is 0.
///
/// Every client must use exactly this function, or one key would land in two
/// partitions and lose its order.
pub(crate) fn partition_for_key(key: &[u8], count: usize) -> Option<usize> {
    // u32 -> usize is lossless on the 32- and 64-bit targets we build for.
    (crc32fast::hash(key) as usize).checked_rem(count)
}

/// Picks partitions, keeping a round-robin position per topic.
#[derive(Debug, Default)]
pub(crate) struct Partitioner {
    next: HashMap<String, usize>,
}

impl Partitioner {
    /// Index of the partition, among `count`, for a record in `topic` with
    /// optional `key`. `None` if `count` is 0.
    pub(crate) fn choose(
        &mut self,
        topic: &str,
        key: Option<&[u8]>,
        count: usize,
    ) -> Option<usize> {
        if let Some(key) = key {
            return partition_for_key(key, count);
        }
        if count == 0 {
            return None;
        }
        let next = self.next.entry(topic.to_owned()).or_default();
        let index = *next % count;
        *next = next.wrapping_add(1);
        Some(index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_hash_is_crc32_ieee() {
        // CRC32("123456789") = 0xCBF43926 = 3_421_780_262 (standard check value).
        assert_eq!(partition_for_key(b"123456789", 10), Some(2));
        assert_eq!(partition_for_key(b"123456789", 1_000), Some(262));
    }

    #[test]
    fn key_hash_is_stable_and_in_range() {
        for count in 1..20 {
            let p = partition_for_key(b"room-42", count).unwrap();
            assert!(p < count);
            assert_eq!(partition_for_key(b"room-42", count), Some(p));
        }
        assert_eq!(partition_for_key(b"k", 0), None);
    }

    #[test]
    fn keyed_records_ignore_round_robin() {
        let mut p = Partitioner::default();
        let first = p.choose("chat", Some(b"room-1"), 3);
        for _ in 0..5 {
            assert_eq!(p.choose("chat", Some(b"room-1"), 3), first);
        }
    }

    #[test]
    fn keyless_records_rotate_per_topic() {
        let mut p = Partitioner::default();
        let chat: Vec<_> = (0..6).map(|_| p.choose("chat", None, 3).unwrap()).collect();
        assert_eq!(chat, [0, 1, 2, 0, 1, 2]);
        assert_eq!(p.choose("stats", None, 2), Some(0));
        assert_eq!(p.choose("chat", None, 3), Some(0));
        assert_eq!(p.choose("chat", None, 0), None);
    }
}
