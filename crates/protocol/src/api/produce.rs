//! Produce, api_key 0 (contract section 5).
//!
//! ```text
//! request:  topic:string  partition:i32  message_set:bytes
//! response: error:i16  base_offset:i64
//! ```
//!
//! The broker replies after appending to its local log (no replication, so
//! there is no `acks` setting).

use bytes::{Buf, BufMut, BytesMut};

use super::{get_message_set_mut, put_message_set};
use crate::error::{DecodeError, EncodeError};
use crate::error_code::ErrorCode;
use crate::primitive::{get_i32, get_i64, get_string, put_string};

/// Append a message set to one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceRequest {
    /// Topic name.
    pub topic: String,
    /// Partition id within the topic.
    pub partition: i32,
    /// Encoded messages, every `offset` 0 (see [`crate::message`]).
    ///
    /// Mutable so the broker can run [`crate::message::assign_offsets`] on
    /// it in place, then append the same bytes to its log.
    pub message_set: BytesMut,
}

impl ProduceRequest {
    /// Writes the body. Fails if `topic` or `message_set` is too long for its
    /// length field; callers discard the buffer on error.
    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), EncodeError> {
        put_string(buf, &self.topic)?;
        buf.put_i32(self.partition);
        put_message_set(buf, &self.message_set)
    }

    /// Reads the body. `message_set` is split off `buf` without copying.
    ///
    /// Takes a [`BytesMut`] (what [`crate::frame::frame_codec`] yields) so
    /// the message set comes out mutable.
    pub fn decode(buf: &mut BytesMut) -> Result<Self, DecodeError> {
        Ok(Self {
            topic: get_string(buf)?,
            partition: get_i32(buf)?,
            message_set: get_message_set_mut(buf)?,
        })
    }
}

/// Result of a Produce request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProduceResponse {
    /// [`ErrorCode::None`] on success.
    pub error: ErrorCode,
    /// Offset given to the first message; `-1` on error.
    pub base_offset: i64,
}

impl ProduceResponse {
    /// A failed response: `error` with `base_offset` `-1`.
    pub fn failed(error: ErrorCode) -> Self {
        Self {
            error,
            base_offset: -1,
        }
    }

    /// Writes the body.
    pub fn encode(&self, buf: &mut impl BufMut) {
        self.error.encode(buf);
        buf.put_i64(self.base_offset);
    }

    /// Reads the body.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self {
            error: ErrorCode::decode(buf)?,
            base_offset: get_i64(buf)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::message::{Message, assign_offsets, decode_message_set, encode_message_set};

    fn request() -> ProduceRequest {
        let mut set = BytesMut::new();
        encode_message_set(
            &mut set,
            &[Message {
                offset: 0,
                timestamp: 1,
                key: None,
                value: Some(Bytes::from_static(b"hello")),
            }],
        )
        .unwrap();
        ProduceRequest {
            topic: "chat".to_owned(),
            partition: 2,
            message_set: set,
        }
    }

    #[test]
    fn request_layout() {
        let req = request();
        let mut buf = Vec::new();
        req.encode(&mut buf).unwrap();
        assert_eq!(&buf[..6], &[0, 4, b'c', b'h', b'a', b't']);
        assert_eq!(&buf[6..10], &2i32.to_be_bytes());
        let set_len = i32::try_from(req.message_set.len()).unwrap();
        assert_eq!(&buf[10..14], &set_len.to_be_bytes());
        assert_eq!(&buf[14..], &req.message_set[..]);
    }

    #[test]
    fn request_round_trip_then_broker_assigns_offsets_in_place() {
        let req = request();
        let mut buf = BytesMut::new();
        req.encode(&mut buf).unwrap();
        let mut got = ProduceRequest::decode(&mut buf).unwrap();
        assert_eq!(got, req);
        assert!(buf.is_empty());

        let set_len = got.message_set.len();
        let ranges = assign_offsets(&mut got.message_set, 40).unwrap();
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0], 0..set_len);
        let stored = decode_message_set(got.message_set.freeze()).unwrap();
        assert_eq!(stored[0].offset, 40);
    }

    #[test]
    fn request_with_null_set_or_truncated_fails() {
        let mut buf = BytesMut::new();
        put_string(&mut buf, "t").unwrap();
        buf.put_i32(0);
        buf.put_i32(-1);
        assert_eq!(
            ProduceRequest::decode(&mut buf),
            Err(DecodeError::InvalidBytesLength(-1))
        );
        let mut short = BytesMut::from(&[0, 5, b'c'][..]);
        assert!(ProduceRequest::decode(&mut short).is_err());
    }

    #[test]
    fn response_round_trip() {
        let resp = ProduceResponse {
            error: ErrorCode::None,
            base_offset: 1234,
        };
        let mut buf = Vec::new();
        resp.encode(&mut buf);
        assert_eq!(buf.len(), 10);
        assert_eq!(ProduceResponse::decode(&mut Bytes::from(buf)), Ok(resp));
    }

    #[test]
    fn failed_response_has_base_offset_minus_one() {
        let resp = ProduceResponse::failed(ErrorCode::CorruptMessage);
        assert_eq!(resp.base_offset, -1);
        let mut buf = Vec::new();
        resp.encode(&mut buf);
        assert_eq!(&buf[..2], &[0, 2]);
    }
}
