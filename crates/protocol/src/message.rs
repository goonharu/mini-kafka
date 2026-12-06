//! Message format and message sets (contract section 4).
//!
//! ```text
//! message =
//!   offset      i64     assigned by the broker
//!   size        i32     bytes after this field (crc32 .. value)
//!   crc32       u32     CRC32 (IEEE) over magic .. value
//!   magic       u8      1 (Kafka's v1 layout, the one with a timestamp)
//!   attributes  u8      0 (reserved)
//!   timestamp   i64     ms since Unix epoch
//!   key         bytes
//!   value       bytes
//! ```
//!
//! `offset` sits outside the CRC, so the broker can write it without
//! recomputing the checksum. A message set is messages back to back, with no
//! header or count; its length comes from the enclosing `bytes` field.

use std::ops::Range;

use bytes::{Buf, BufMut, Bytes};
use crc32fast::Hasher;

use crate::error::{DecodeError, EncodeError};
use crate::primitive::{get_i32, get_i64, get_u8, get_u32};

/// The only message format version accepted: Kafka's v1 layout, the first
/// with a timestamp (D2). Any other value is [`DecodeError::UnsupportedMagic`].
pub const MAGIC: u8 = 1;

/// Bytes before a message's `size`-counted part: `offset` (8) + `size` (4).
pub const LOG_OVERHEAD: usize = 12;

/// Smallest valid `size`: crc32 (4) + magic (1) + attributes (1) +
/// timestamp (8) + key length (4) + value length (4).
pub const MIN_MESSAGE_SIZE: usize = 22;

/// One message, as carried in Produce and Fetch message sets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// Position in the partition. Producers send 0; the broker assigns it.
    pub offset: i64,
    /// Milliseconds since the Unix epoch.
    pub timestamp: i64,
    /// Optional key, e.g. to pick a partition.
    pub key: Option<Bytes>,
    /// Payload; `None` is a null value, distinct from an empty one.
    pub value: Option<Bytes>,
}

/// Length of an optional `bytes` field's data (0 for null).
fn data_len(field: Option<&Bytes>) -> usize {
    field.map_or(0, Bytes::len)
}

/// The `i32` length prefix of a `bytes` field: `-1` for null.
fn length_prefix(field: Option<&Bytes>) -> Result<i32, EncodeError> {
    match field {
        None => Ok(-1),
        Some(data) => {
            i32::try_from(data.len()).map_err(|_| EncodeError::BytesTooLong { len: data.len() })
        }
    }
}

impl Message {
    /// Total bytes [`Message::encode`] writes, including `offset` and `size`.
    pub fn encoded_len(&self) -> usize {
        LOG_OVERHEAD
            + MIN_MESSAGE_SIZE
            + data_len(self.key.as_ref())
            + data_len(self.value.as_ref())
    }

    /// Writes the message, computing `size` and `crc32`.
    ///
    /// Writes nothing and fails if the key, the value or the whole message is
    /// too long for its length field.
    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), EncodeError> {
        let key_len = length_prefix(self.key.as_ref())?;
        let value_len = length_prefix(self.value.as_ref())?;
        let size = self.encoded_len() - LOG_OVERHEAD;
        let size_field = i32::try_from(size).map_err(|_| EncodeError::MessageTooLarge { size })?;

        // Hash the covered fields exactly as they are written below, so the
        // CRC can go out before them without buffering the message twice.
        let attributes = 0u8;
        let mut crc = Hasher::new();
        crc.update(&[MAGIC, attributes]);
        crc.update(&self.timestamp.to_be_bytes());
        crc.update(&key_len.to_be_bytes());
        crc.update(self.key.as_deref().unwrap_or_default());
        crc.update(&value_len.to_be_bytes());
        crc.update(self.value.as_deref().unwrap_or_default());

        buf.put_i64(self.offset);
        buf.put_i32(size_field);
        buf.put_u32(crc.finalize());
        buf.put_u8(MAGIC);
        buf.put_u8(attributes);
        buf.put_i64(self.timestamp);
        buf.put_i32(key_len);
        buf.put_slice(self.key.as_deref().unwrap_or_default());
        buf.put_i32(value_len);
        buf.put_slice(self.value.as_deref().unwrap_or_default());
        Ok(())
    }

    /// Reads one whole message and checks its `size`, `magic`, `attributes`
    /// and CRC.
    ///
    /// When `buf` is a [`Bytes`], `key` and `value` share its memory.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        let offset = get_i64(buf)?;
        let size = get_i32(buf)?;
        let len = check_size(size)?;
        let remaining = buf.remaining();
        if remaining < len {
            return Err(DecodeError::UnexpectedEof {
                needed: len,
                remaining,
            });
        }
        let body = buf.copy_to_bytes(len);
        let layout = check_body(&body, size)?;
        Ok(Self {
            offset,
            timestamp: layout.timestamp,
            key: layout.key.map(|range| body.slice(range)),
            value: layout.value.map(|range| body.slice(range)),
        })
    }
}

/// Turns a `size` field into a length, rejecting values below the minimum.
fn check_size(size: i32) -> Result<usize, DecodeError> {
    usize::try_from(size)
        .ok()
        .filter(|&n| n >= MIN_MESSAGE_SIZE)
        .ok_or(DecodeError::InvalidMessageSize(size))
}

/// Where the fields of a checked message body are.
struct BodyLayout {
    timestamp: i64,
    key: Option<Range<usize>>,
    value: Option<Range<usize>>,
}

/// Checks a message's `size`-counted part (`crc32` .. `value`) and finds its
/// fields, without copying anything.
///
/// `body` must be exactly `size` bytes. This is the one place that decides
/// whether a message is valid: decoding and offset assignment both use it.
fn check_body(body: &[u8], size: i32) -> Result<BodyLayout, DecodeError> {
    let mut rest = body;
    let stored = get_u32(&mut rest)?;
    // Check magic before the CRC: a future magic may cover other fields.
    let magic = get_u8(&mut &rest[..])?;
    if magic != MAGIC {
        return Err(DecodeError::UnsupportedMagic(magic));
    }
    let computed = crc32fast::hash(rest);
    if stored != computed {
        return Err(DecodeError::CrcMismatch { stored, computed });
    }
    rest.advance(1); // magic, checked above
    let attributes = get_u8(&mut rest)?;
    if attributes != 0 {
        return Err(DecodeError::UnsupportedAttributes(attributes));
    }
    let timestamp = get_i64(&mut rest)?;
    let key = take_bytes_field(body, &mut rest, size)?;
    let value = take_bytes_field(body, &mut rest, size)?;
    if !rest.is_empty() {
        return Err(DecodeError::InvalidMessageSize(size));
    }
    Ok(BodyLayout {
        timestamp,
        key,
        value,
    })
}

/// Reads a `bytes` field's length from `rest` and skips its data, returning
/// the data's range within `body` (`None` for null).
///
/// A length that disagrees with `size` means a bad message, not a short
/// buffer: the buffer held all `size` bytes.
fn take_bytes_field(
    body: &[u8],
    rest: &mut &[u8],
    size: i32,
) -> Result<Option<Range<usize>>, DecodeError> {
    let bad_size = DecodeError::InvalidMessageSize(size);
    let len = get_i32(rest).map_err(|_| bad_size.clone())?;
    if len == -1 {
        return Ok(None);
    }
    let len = usize::try_from(len).map_err(|_| bad_size.clone())?;
    if rest.len() < len {
        return Err(bad_size);
    }
    let start = body.len() - rest.len();
    rest.advance(len);
    Ok(Some(start..start + len))
}

/// Writes messages back to back as a message set.
///
/// If a message fails to encode, the ones before it stay written; callers
/// discard the buffer on error.
pub fn encode_message_set(buf: &mut impl BufMut, messages: &[Message]) -> Result<(), EncodeError> {
    for message in messages {
        message.encode(buf)?;
    }
    Ok(())
}

/// Reads every whole message in a message set, dropping a partial last one.
///
/// A Fetch response is cut at `max_bytes` without regard to message
/// boundaries, so its set may end in a truncated message (contract section
/// 6). Decoding stops once fewer than `12 + size` bytes are left; the caller
/// fetches again from the last returned offset + 1. Any other problem in a
/// message (bad `size`, CRC, `magic`, `attributes`) is an error.
pub fn decode_message_set(mut set: Bytes) -> Result<Vec<Message>, DecodeError> {
    let mut messages = Vec::new();
    while set.len() >= LOG_OVERHEAD {
        let len = check_size(peek_size(&set))?;
        if set.len() < LOG_OVERHEAD + len {
            break; // partial tail
        }
        messages.push(Message::decode(&mut set)?);
    }
    Ok(messages)
}

/// Reads the `size` field of the message at the start of `at`, which must
/// hold at least [`LOG_OVERHEAD`] bytes.
fn peek_size(at: &[u8]) -> i32 {
    i32::from_be_bytes([at[8], at[9], at[10], at[11]])
}

/// Checks every message in a produced message set, then writes consecutive
/// offsets into their `offset` fields, starting at `base_offset`.
///
/// This is the broker's produce path (contract section 4): it works on the
/// raw bytes, so the set can be appended to the log as-is afterwards, with no
/// decoding into [`Message`]s and no re-encoding. `offset` is outside the CRC,
/// so no checksum changes. Whatever offsets the producer sent are ignored.
///
/// Returns where each message sits in `set`, in order: the message in
/// `ranges[i]` now has offset `base_offset + i`, and `ranges[i].len()` is its
/// whole size (`12 + size`). The partition's next offset is
/// `base_offset + ranges.len()`. Storage uses the ranges for its offset index
/// and per-message size checks without parsing the set a second time. An
/// empty set returns no ranges.
///
/// All messages are checked before any offset is written, so on error `set`
/// is unchanged. A producer has no reason to send a partial message, so a
/// set that ends in one fails with [`DecodeError::PartialMessage`]. Every
/// error this returns is a corrupt message (see
/// [`DecodeError::is_corrupt_message`]).
pub fn assign_offsets(set: &mut [u8], base_offset: i64) -> Result<Vec<Range<usize>>, DecodeError> {
    let mut ranges = Vec::new();
    let mut pos = 0;
    while pos < set.len() {
        let rest = &set[pos..];
        if rest.len() < LOG_OVERHEAD {
            return Err(DecodeError::PartialMessage { len: rest.len() });
        }
        let size = peek_size(rest);
        let len = check_size(size)?;
        let Some(body) = rest.get(LOG_OVERHEAD..LOG_OVERHEAD + len) else {
            return Err(DecodeError::PartialMessage { len: rest.len() });
        };
        check_body(body, size)?;
        let end = pos + LOG_OVERHEAD + len;
        ranges.push(pos..end);
        pos = end;
    }
    // Offsets are i64 and grow by one per message: overflow would take
    // centuries at any realistic rate, so plain addition is fine.
    for (offset, range) in (base_offset..).zip(&ranges) {
        set[range.start..range.start + 8].copy_from_slice(&offset.to_be_bytes());
    }
    Ok(ranges)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(offset: i64, key: Option<&'static [u8]>, value: Option<&'static [u8]>) -> Message {
        Message {
            offset,
            timestamp: 1_765_000_000_000,
            key: key.map(Bytes::from_static),
            value: value.map(Bytes::from_static),
        }
    }

    fn encode(m: &Message) -> Vec<u8> {
        let mut buf = Vec::new();
        m.encode(&mut buf).unwrap();
        buf
    }

    /// Recomputes the CRC after a test edits covered bytes on purpose.
    fn reseal(buf: &mut [u8]) {
        let crc = crc32fast::hash(&buf[16..]);
        buf[12..16].copy_from_slice(&crc.to_be_bytes());
    }

    #[test]
    fn crc_is_ieee_not_castagnoli() {
        // Standard check value of CRC-32/ISO-HDLC (IEEE); CRC32C would be 0xE3069283.
        assert_eq!(crc32fast::hash(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn layout_and_crc_coverage() {
        let m = Message {
            offset: 5,
            timestamp: 0,
            key: None,
            value: Some(Bytes::from_static(b"hi")),
        };
        let buf = encode(&m);
        assert_eq!(buf.len(), m.encoded_len());
        assert_eq!(&buf[0..8], &5i64.to_be_bytes());
        assert_eq!(&buf[8..12], &24i32.to_be_bytes());
        let covered = [
            &[1u8, 0][..],          // magic 1 (D2), attributes
            &[0; 8],                // timestamp
            &(-1i32).to_be_bytes(), // null key
            &2i32.to_be_bytes(),    // value length
            b"hi",
        ]
        .concat();
        assert_eq!(&buf[16..], &covered[..]);
        assert_eq!(&buf[12..16], &crc32fast::hash(&covered).to_be_bytes());
    }

    #[test]
    fn round_trips_null_empty_and_present_fields() {
        for m in [
            msg(0, None, None),
            msg(1, Some(b""), Some(b"")),
            msg(2, Some(b"user-7"), Some(b"hello")),
            msg(i64::MAX, None, Some(b"v")),
        ] {
            let mut r = Bytes::from(encode(&m));
            assert_eq!(Message::decode(&mut r), Ok(m));
            assert!(r.is_empty());
        }
    }

    #[test]
    fn offset_is_outside_the_crc() {
        let mut buf = encode(&msg(0, None, Some(b"x")));
        buf[0..8].copy_from_slice(&42i64.to_be_bytes());
        let got = Message::decode(&mut Bytes::from(buf)).unwrap();
        assert_eq!(got.offset, 42);
    }

    #[test]
    fn flipped_value_bit_is_crc_mismatch() {
        let mut buf = encode(&msg(0, None, Some(b"hello")));
        let last = buf.len() - 1;
        buf[last] ^= 0x01;
        let err = Message::decode(&mut Bytes::from(buf)).unwrap_err();
        assert!(matches!(err, DecodeError::CrcMismatch { .. }));
        assert!(err.is_corrupt_message());
    }

    #[test]
    fn unknown_magic_is_rejected_before_crc() {
        // 0 is Kafka's layout without a timestamp (rejected by D2); 2 is
        // Kafka's record batch. The CRC still matches, so magic is checked first.
        for magic in [0, 2] {
            let mut buf = encode(&msg(0, None, Some(b"x")));
            buf[16] = magic;
            assert_eq!(
                Message::decode(&mut Bytes::from(buf)),
                Err(DecodeError::UnsupportedMagic(magic))
            );
        }
    }

    #[test]
    fn nonzero_attributes_are_rejected() {
        let mut buf = encode(&msg(0, None, Some(b"x")));
        buf[17] = 1;
        reseal(&mut buf);
        assert_eq!(
            Message::decode(&mut Bytes::from(buf)),
            Err(DecodeError::UnsupportedAttributes(1))
        );
    }

    #[test]
    fn size_below_minimum_is_invalid() {
        let mut buf = encode(&msg(0, None, None));
        buf[8..12].copy_from_slice(&21i32.to_be_bytes());
        assert_eq!(
            Message::decode(&mut Bytes::from(buf)),
            Err(DecodeError::InvalidMessageSize(21))
        );
    }

    #[test]
    fn size_disagreeing_with_fields_is_invalid() {
        // One stray byte inside `size` after the value.
        let mut buf = encode(&msg(0, None, Some(b"x")));
        buf.push(0);
        let size = i32::try_from(buf.len() - LOG_OVERHEAD).unwrap();
        buf[8..12].copy_from_slice(&size.to_be_bytes());
        reseal(&mut buf);
        assert_eq!(
            Message::decode(&mut Bytes::from(buf)),
            Err(DecodeError::InvalidMessageSize(size))
        );

        // Value length claims more bytes than `size` holds.
        let mut buf = encode(&msg(0, None, Some(b"x")));
        let at = buf.len() - 5;
        buf[at..at + 4].copy_from_slice(&9i32.to_be_bytes());
        reseal(&mut buf);
        assert!(matches!(
            Message::decode(&mut Bytes::from(buf)),
            Err(DecodeError::InvalidMessageSize(_))
        ));
    }

    #[test]
    fn truncated_message_is_eof() {
        let buf = encode(&msg(0, None, Some(b"hello")));
        let mut r = Bytes::from(buf).slice(..30);
        assert!(matches!(
            Message::decode(&mut r),
            Err(DecodeError::UnexpectedEof { .. })
        ));
    }

    #[test]
    fn decoded_value_shares_memory() {
        let src = Bytes::from(encode(&msg(0, None, Some(b"payload"))));
        let value_ptr = src[src.len() - 7..].as_ptr();
        let got = Message::decode(&mut src.clone()).unwrap();
        assert_eq!(got.value.unwrap().as_ptr(), value_ptr);
    }

    #[test]
    fn message_set_round_trip() {
        let messages = vec![
            msg(10, None, Some(b"a")),
            msg(11, Some(b"k"), Some(b"bb")),
            msg(12, None, None),
        ];
        let mut buf = Vec::new();
        encode_message_set(&mut buf, &messages).unwrap();
        assert_eq!(decode_message_set(Bytes::from(buf)), Ok(messages));
    }

    #[test]
    fn empty_message_set_decodes_to_nothing() {
        assert_eq!(decode_message_set(Bytes::new()), Ok(vec![]));
        let mut buf = Vec::new();
        encode_message_set(&mut buf, &[]).unwrap();
        assert!(buf.is_empty());
    }

    #[test]
    fn message_set_cut_anywhere_yields_only_whole_messages() {
        let messages = vec![
            msg(0, None, Some(b"first")),
            msg(1, Some(b"key"), Some(b"second")),
            msg(2, None, Some(b"third!")),
        ];
        let mut buf = Vec::new();
        encode_message_set(&mut buf, &messages).unwrap();
        let ends: Vec<usize> = messages
            .iter()
            .scan(0, |end, m| {
                *end += m.encoded_len();
                Some(*end)
            })
            .collect();
        let set = Bytes::from(buf);
        for cut in 0..=set.len() {
            let whole = ends.iter().filter(|&&end| end <= cut).count();
            let got = decode_message_set(set.slice(..cut)).unwrap();
            assert_eq!(got, messages[..whole], "cut at {cut}");
        }
    }

    #[test]
    fn message_set_with_corrupt_message_fails() {
        let mut buf = Vec::new();
        encode_message_set(
            &mut buf,
            &[msg(0, None, Some(b"ok")), msg(1, None, Some(b"bad"))],
        )
        .unwrap();
        let last = buf.len() - 1;
        buf[last] ^= 0xFF;
        let err = decode_message_set(Bytes::from(buf)).unwrap_err();
        assert!(matches!(err, DecodeError::CrcMismatch { .. }));
    }

    #[test]
    fn message_set_with_bad_size_fails_instead_of_stopping() {
        let mut buf = encode(&msg(0, None, None));
        buf[8..12].copy_from_slice(&(-5i32).to_be_bytes());
        assert_eq!(
            decode_message_set(Bytes::from(buf)),
            Err(DecodeError::InvalidMessageSize(-5))
        );
    }

    /// A set as a producer sends it: every offset 0.
    fn produced_set() -> Vec<u8> {
        let mut buf = Vec::new();
        encode_message_set(
            &mut buf,
            &[
                msg(0, None, Some(b"one")),
                msg(0, Some(b"k"), Some(b"two")),
                msg(0, None, None),
            ],
        )
        .unwrap();
        buf
    }

    #[test]
    fn assign_offsets_numbers_messages_and_keeps_crcs_valid() {
        let mut set = produced_set();
        assert_eq!(assign_offsets(&mut set, 100).map(|r| r.len()), Ok(3));
        let got = decode_message_set(Bytes::from(set)).unwrap();
        let offsets: Vec<i64> = got.iter().map(|m| m.offset).collect();
        assert_eq!(offsets, [100, 101, 102]);
        assert_eq!(got[1].key.as_deref(), Some(&b"k"[..]));
    }

    #[test]
    fn assign_offsets_returns_each_message_range_in_order() {
        let mut set = produced_set();
        let first = msg(0, None, Some(b"one")).encoded_len();
        let second = msg(0, Some(b"k"), Some(b"two")).encoded_len();
        let ranges = assign_offsets(&mut set, 100).unwrap();
        assert_eq!(
            ranges,
            [0..first, first..first + second, first + second..set.len()]
        );
        for (offset, range) in (100i64..).zip(&ranges) {
            // Each range is one whole message: decoding it alone gives the
            // stamped offset and uses up every byte.
            let mut one = Bytes::copy_from_slice(&set[range.clone()]);
            assert_eq!(Message::decode(&mut one).map(|m| m.offset), Ok(offset));
            assert!(one.is_empty());
        }
    }

    #[test]
    fn assign_offsets_overwrites_whatever_the_producer_sent() {
        let mut set = Vec::new();
        encode_message_set(&mut set, &[msg(77, None, Some(b"x"))]).unwrap();
        assign_offsets(&mut set, 5).unwrap();
        assert_eq!(&set[0..8], &5i64.to_be_bytes());
    }

    #[test]
    fn assign_offsets_on_empty_set_returns_no_ranges() {
        assert_eq!(assign_offsets(&mut [], 9), Ok(vec![]));
    }

    #[test]
    fn assign_offsets_rejects_corrupt_message_and_leaves_set_unchanged() {
        let mut set = produced_set();
        // Last byte of the second message's value ("two"): covered by its CRC.
        let first_len = msg(0, None, Some(b"one")).encoded_len();
        let second_len = msg(0, Some(b"k"), Some(b"two")).encoded_len();
        set[first_len + second_len - 1] ^= 0xFF;
        let before = set.clone();
        let err = assign_offsets(&mut set, 100).unwrap_err();
        assert!(err.is_corrupt_message(), "{err:?}");
        assert_eq!(set, before);
    }

    #[test]
    fn assign_offsets_rejects_any_partial_tail() {
        let full = produced_set();
        let first_end = msg(0, None, Some(b"one")).encoded_len();
        let second_end = first_end + msg(0, Some(b"k"), Some(b"two")).encoded_len();
        for cut in (1..full.len()).filter(|&c| c != first_end && c != second_end) {
            let mut set = full[..cut].to_vec();
            let err = assign_offsets(&mut set, 0).unwrap_err();
            assert!(
                matches!(err, DecodeError::PartialMessage { .. }),
                "cut at {cut}: {err:?}"
            );
            assert!(err.is_corrupt_message());
        }
        let mut whole_two = full[..second_end].to_vec();
        assert_eq!(
            assign_offsets(&mut whole_two, 0),
            Ok(vec![0..first_end, first_end..second_end])
        );
    }

    #[test]
    fn assign_offsets_rejects_bad_size() {
        let mut set = produced_set();
        set[8..12].copy_from_slice(&3i32.to_be_bytes());
        assert_eq!(
            assign_offsets(&mut set, 0),
            Err(DecodeError::InvalidMessageSize(3))
        );
    }
}
