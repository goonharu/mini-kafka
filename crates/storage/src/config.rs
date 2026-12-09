//! Per-log configuration (storage contract §12).
//!
//! Only the M1 fields are here. `segment_ms`, `flush_interval`, retention and
//! `data_dir` arrive with the code that uses them (M3, `LogManager`).

use crate::error::{Result, StorageError};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;

/// Largest allowed `segment_bytes`: index positions are `u32` (§5), and 2 GiB
/// leaves room for one oversized message set past the limit.
pub const MAX_SEGMENT_BYTES: u64 = 2 * GIB;

/// Largest allowed index buffer, in entries (8 MiB of memory per active
/// segment). Stops a tiny `index_interval_bytes` from allocating gigabytes.
pub const MAX_INDEX_ENTRIES: usize = 1 << 20;

/// Configuration for one partition's log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogConfig {
    /// Roll to a new segment once the next append would push the active one
    /// past this many bytes (§6). Default 64 MiB, max 2 GiB.
    pub segment_bytes: u64,
    /// Log bytes between two index entries (§5). Default 4 KiB.
    pub index_interval_bytes: u64,
    /// Largest single message, header included (`12 + size`), in bytes.
    /// Bigger ones are rejected with error 10. Default 1 MiB.
    ///
    /// **M0 open question 5:** may become one deploy-wide setting shared with
    /// the broker and producer; only the default changes here.
    pub max_message_bytes: u64,
    /// Whether a read returns at least one whole message even if it is bigger
    /// than `max_bytes` (KIP-74, §7). Default `true`, as proposed.
    ///
    /// **M0 open question 3:** if the group picks "return the cut" instead,
    /// set this default to `false`.
    pub min_one_message: bool,
}

impl Default for LogConfig {
    fn default() -> LogConfig {
        LogConfig {
            segment_bytes: 64 * MIB,
            index_interval_bytes: 4 * KIB,
            max_message_bytes: MIB,
            min_one_message: true,
        }
    }
}

impl LogConfig {
    /// Checks that the values are usable together.
    pub fn validate(&self) -> Result<()> {
        let fail = |msg: String| Err(StorageError::InvalidConfig(msg));
        if self.segment_bytes == 0 || self.segment_bytes > MAX_SEGMENT_BYTES {
            return fail(format!(
                "segment_bytes {} must be in 1..={MAX_SEGMENT_BYTES}",
                self.segment_bytes
            ));
        }
        if self.index_interval_bytes == 0 {
            return fail("index_interval_bytes must be at least 1".into());
        }
        if self.max_message_bytes == 0 || self.max_message_bytes > u64::from(u32::MAX) {
            return fail(format!(
                "max_message_bytes {} must be in 1..={}",
                self.max_message_bytes,
                u32::MAX
            ));
        }
        if self.index_capacity() > MAX_INDEX_ENTRIES {
            return fail(format!(
                "segment_bytes / index_interval_bytes needs {} index entries, max {MAX_INDEX_ENTRIES}",
                self.index_capacity()
            ));
        }
        Ok(())
    }

    /// Slots to pre-allocate for a segment's index:
    /// `segment_bytes / index_interval_bytes + 1`.
    ///
    /// Enough for any segment that stays within `segment_bytes`: entries sit at
    /// positions at least `index_interval_bytes` apart and never at 0, so a
    /// segment of `n` bytes has at most `n / index_interval_bytes` of them.
    /// Only a single message set bigger than `segment_bytes` (which gets a
    /// segment to itself) can exceed it; the index then skips entries.
    pub fn index_capacity(&self) -> usize {
        let n = self.segment_bytes / self.index_interval_bytes.max(1) + 1;
        usize::try_from(n).unwrap_or(usize::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_contract_and_validate() {
        let c = LogConfig::default();
        assert_eq!(c.segment_bytes, 64 * MIB);
        assert_eq!(c.index_interval_bytes, 4 * KIB);
        assert_eq!(c.max_message_bytes, MIB);
        assert!(c.min_one_message);
        c.validate().unwrap();
        assert_eq!(c.index_capacity(), 16_385);
    }

    #[test]
    fn validate_rejects_bad_values() {
        let bad = [
            LogConfig {
                segment_bytes: 0,
                ..Default::default()
            },
            LogConfig {
                segment_bytes: MAX_SEGMENT_BYTES + 1,
                ..Default::default()
            },
            LogConfig {
                index_interval_bytes: 0,
                ..Default::default()
            },
            LogConfig {
                max_message_bytes: 0,
                ..Default::default()
            },
            LogConfig {
                index_interval_bytes: 1, // 64 Mi entries
                ..Default::default()
            },
        ];
        for c in bad {
            assert!(
                matches!(c.validate(), Err(StorageError::InvalidConfig(_))),
                "{c:?}"
            );
        }
    }

    #[test]
    fn index_capacity_formula() {
        let c = LogConfig {
            segment_bytes: 1000,
            index_interval_bytes: 100,
            ..Default::default()
        };
        assert_eq!(c.index_capacity(), 11);
        let c = LogConfig {
            segment_bytes: 1050,
            index_interval_bytes: 100,
            ..Default::default()
        };
        assert_eq!(c.index_capacity(), 11);
    }
}
