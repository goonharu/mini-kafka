//! The offset-stamping seam (storage contract §4, step 2 of the produce path).
//!
//! **Temporary.** The contract says `Log::append` calls
//! `mk_protocol::assign_offsets(set, next_offset)`, which checks every
//! message's `size`, `magic` and CRC, then writes consecutive offsets into
//! the `offset` fields. That function is on an unmerged branch (Track 3,
//! PR #4), and tracks never build against unmerged branches (AGENTS.md §5).
//! So the `Log` is given an [`OffsetStamper`] instead. Once #4 merges, a
//! stamper that calls `assign_offsets` becomes the default and this trait can
//! stay as a test hook or go.

use crate::error::StampError;

/// Validates a produced message set and writes offsets into it.
///
/// Contract for implementations (same as `assign_offsets`):
/// - `set` is a protocol message set (§4 layout): messages back to back, each
///   `offset:i64 size:i32 crc32:u32 magic:u8 attributes:u8 timestamp:i64
///   key:bytes value:bytes`, big-endian.
/// - Check **every** message before writing **any** offset. On error, leave
///   `set` unchanged.
/// - On success, write `base_offset, base_offset + 1, ...` into the `offset`
///   fields and return the number of messages.
/// - A trailing partial message is an error, not something to skip.
pub trait OffsetStamper: Send + Sync {
    /// Validates `set`, stamps offsets from `base_offset`, returns the count.
    fn stamp(&self, set: &mut [u8], base_offset: i64) -> Result<usize, StampError>;
}

/// Bytes before a message's body: `offset:i64` + `size:i32` (protocol §4).
pub const LOG_OVERHEAD: usize = 12;

/// Reads the `offset` and `size` header fields at the start of `bytes`.
/// `None` if fewer than 12 bytes are given.
pub fn read_header(bytes: &[u8]) -> Option<(i64, i32)> {
    let offset = i64::from_be_bytes(bytes.get(..8)?.try_into().ok()?);
    let size = i32::from_be_bytes(bytes.get(8..12)?.try_into().ok()?);
    Some((offset, size))
}

/// Test double for `mk_protocol::assign_offsets`: same checks, same result.
#[cfg(test)]
pub mod testing {
    use super::*;

    /// Smallest valid `size`: crc 4 + magic 1 + attributes 1 + timestamp 8 +
    /// key length 4 + value length 4.
    const MIN_SIZE: usize = 22;

    /// Stamper that validates the §4 layout and CRC32 (IEEE) like the real one.
    #[derive(Debug, Default)]
    pub struct FakeStamper;

    impl OffsetStamper for FakeStamper {
        fn stamp(&self, set: &mut [u8], base_offset: i64) -> Result<usize, StampError> {
            let mut starts = Vec::new();
            let mut pos = 0;
            while pos < set.len() {
                let rest = &set[pos..];
                let (_, size) = read_header(rest).ok_or("partial message header")?;
                let size = usize::try_from(size).map_err(|_| "negative size")?;
                if size < MIN_SIZE {
                    return Err(format!("size {size} below minimum").into());
                }
                let body = rest
                    .get(LOG_OVERHEAD..LOG_OVERHEAD + size)
                    .ok_or("partial message body")?;
                check_body(body)?;
                starts.push(pos);
                pos += LOG_OVERHEAD + size;
            }
            for (offset, &start) in (base_offset..).zip(&starts) {
                set[start..start + 8].copy_from_slice(&offset.to_be_bytes());
            }
            Ok(starts.len())
        }
    }

    /// `body` = everything after `size`: crc, magic, attributes, timestamp,
    /// key, value.
    fn check_body(body: &[u8]) -> Result<(), StampError> {
        let crc = u32::from_be_bytes(body[..4].try_into()?);
        if crc32fast::hash(&body[4..]) != crc {
            return Err("crc mismatch".into());
        }
        if body[4] != 0 {
            return Err(format!("unknown magic {}", body[4]).into());
        }
        // key and value: i32 length (-1 = null) + bytes; must end exactly at the body end.
        let mut at = 14;
        for _ in 0..2 {
            let len = i32::from_be_bytes(body.get(at..at + 4).ok_or("short body")?.try_into()?);
            at += 4 + if len == -1 {
                0
            } else {
                usize::try_from(len).map_err(|_| "bad length")?
            };
        }
        if at != body.len() {
            return Err("key/value lengths do not match size".into());
        }
        Ok(())
    }

    /// Encodes one message in the §4 layout with offset 0 (as a producer
    /// sends it), timestamp 0 and a valid CRC.
    pub fn encode_message(key: Option<&[u8]>, value: Option<&[u8]>) -> Vec<u8> {
        let mut body = vec![0, 0]; // magic, attributes
        body.extend_from_slice(&0i64.to_be_bytes()); // timestamp
        for field in [key, value] {
            match field {
                None => body.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(b) => {
                    body.extend_from_slice(&(b.len() as i32).to_be_bytes());
                    body.extend_from_slice(b);
                }
            }
        }
        let mut msg = 0i64.to_be_bytes().to_vec();
        msg.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        msg.extend_from_slice(&crc32fast::hash(&body).to_be_bytes());
        msg.extend_from_slice(&body);
        msg
    }

    /// Concatenates messages with the given values into one message set.
    pub fn message_set(values: &[&[u8]]) -> Vec<u8> {
        values
            .iter()
            .flat_map(|v| encode_message(None, Some(v)))
            .collect()
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn stamps_consecutive_offsets() {
            let mut set = message_set(&[b"a", b"bb", b"ccc"]);
            assert_eq!(FakeStamper.stamp(&mut set, 40).unwrap(), 3);
            let mut pos = 0;
            for expected in 40..43 {
                let (offset, size) = read_header(&set[pos..]).unwrap();
                assert_eq!(offset, expected);
                pos += LOG_OVERHEAD + size as usize;
            }
            assert_eq!(pos, set.len());
        }

        #[test]
        fn empty_set_is_zero_messages() {
            assert_eq!(FakeStamper.stamp(&mut [], 5).unwrap(), 0);
        }

        #[test]
        fn corrupt_crc_rejects_whole_set_unchanged() {
            let mut set = message_set(&[b"one", b"two"]);
            let last = set.len() - 1;
            set[last] ^= 0xFF;
            let before = set.clone();
            assert!(FakeStamper.stamp(&mut set, 0).is_err());
            assert_eq!(set, before);
        }

        #[test]
        fn partial_tail_is_rejected() {
            let full = message_set(&[b"one", b"two"]);
            let first = encode_message(None, Some(b"one")).len();
            for cut in (1..full.len()).filter(|&c| c != first) {
                let mut set = full[..cut].to_vec();
                assert!(FakeStamper.stamp(&mut set, 0).is_err(), "cut {cut}");
            }
        }

        #[test]
        fn key_and_null_value_round_trip() {
            let mut set = encode_message(Some(b"room-1"), None);
            assert_eq!(FakeStamper.stamp(&mut set, 0).unwrap(), 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_header_parses_big_endian() {
        let mut b = 7i64.to_be_bytes().to_vec();
        b.extend_from_slice(&300i32.to_be_bytes());
        assert_eq!(read_header(&b), Some((7, 300)));
        assert_eq!(read_header(&b[..11]), None);
    }
}
