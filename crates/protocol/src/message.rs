//! Message format and message sets (contract section 4).
//!
//! ```text
//! message =
//!   offset      i64     assigned by the broker
//!   size        i32     bytes after this field (crc32 .. value)
//!   crc32       u32     CRC32 (IEEE) over magic .. value
//!   magic       u8      0
//!   attributes  u8      0 (reserved)
//!   timestamp   i64     ms since Unix epoch
//!   key         bytes
//!   value       bytes
//! ```
//!
//! `offset` sits outside the CRC, so the broker can write it without
//! recomputing the checksum. A message set is messages back to back, with no
//! header or count; its length comes from the enclosing `bytes` field.

use bytes::{Buf, BufMut, Bytes};
use crc32fast::Hasher;

use crate::error::{DecodeError, EncodeError};
use crate::primitive::{get_bytes, get_i32, get_i64, get_u8, get_u32};

/// The only message format version defined so far.
pub const MAGIC: u8 = 0;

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
        let len = usize::try_from(size)
            .ok()
            .filter(|&n| n >= MIN_MESSAGE_SIZE)
            .ok_or(DecodeError::InvalidMessageSize(size))?;
        let remaining = buf.remaining();
        if remaining < len {
            return Err(DecodeError::UnexpectedEof {
                needed: len,
                remaining,
            });
        }
        let mut body = buf.copy_to_bytes(len);

        let stored = get_u32(&mut body)?;
        // Check magic before the CRC: a future magic may cover other fields.
        let magic = get_u8(&mut body.clone())?;
        if magic != MAGIC {
            return Err(DecodeError::UnsupportedMagic(magic));
        }
        let computed = crc32fast::hash(&body);
        if stored != computed {
            return Err(DecodeError::CrcMismatch { stored, computed });
        }

        body.advance(1); // magic, checked above
        let attributes = get_u8(&mut body)?;
        if attributes != 0 {
            return Err(DecodeError::UnsupportedAttributes(attributes));
        }
        let timestamp = get_i64(&mut body)?;
        // Key and value lengths that disagree with `size` mean a bad message,
        // not a short buffer: the buffer held all `size` bytes.
        let bad_size = |_| DecodeError::InvalidMessageSize(size);
        let key = get_bytes(&mut body).map_err(bad_size)?;
        let value = get_bytes(&mut body).map_err(bad_size)?;
        if body.has_remaining() {
            return Err(DecodeError::InvalidMessageSize(size));
        }
        Ok(Self {
            offset,
            timestamp,
            key,
            value,
        })
    }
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
        let size = i32::from_be_bytes([set[8], set[9], set[10], set[11]]);
        let len = usize::try_from(size)
            .ok()
            .filter(|&n| n >= MIN_MESSAGE_SIZE)
            .ok_or(DecodeError::InvalidMessageSize(size))?;
        if set.len() < LOG_OVERHEAD + len {
            break; // partial tail
        }
        messages.push(Message::decode(&mut set)?);
    }
    Ok(messages)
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
            &[0u8, 0][..],          // magic, attributes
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
        let mut buf = encode(&msg(0, None, Some(b"x")));
        buf[16] = 2;
        assert_eq!(
            Message::decode(&mut Bytes::from(buf)),
            Err(DecodeError::UnsupportedMagic(2))
        );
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
}
