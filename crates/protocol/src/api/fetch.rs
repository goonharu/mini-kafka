//! Fetch, api_key 1 (contract section 6).
//!
//! ```text
//! request:  topic:string  partition:i32  offset:i64
//!           max_bytes:i32  max_wait_ms:i32  min_bytes:i32
//! response: error:i16  high_watermark:i64  message_set:bytes   <- always last
//! ```
//!
//! Pull model with long-polling: the broker answers once `min_bytes` are
//! available or `max_wait_ms` has passed. `message_set` comes last so the
//! broker can write everything before it with
//! [`FetchResponse::encode_frame_prefix`] and then `sendfile()` the bytes
//! straight from the segment file (Kafka paper: zero-copy).
//!
//! The broker cuts the set at `max_bytes` without parsing, so it may end in a
//! partial message; [`crate::message::decode_message_set`] drops it.

use bytes::{Buf, BufMut, Bytes};

use super::{get_message_set, put_message_set};
use crate::error::{DecodeError, EncodeError};
use crate::error_code::ErrorCode;
use crate::frame::MAX_FRAME_LEN;
use crate::header::ResponseHeader;
use crate::primitive::{get_i32, get_i64, get_string, put_string};

/// Read messages from one partition, starting at an offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchRequest {
    /// Topic name.
    pub topic: String,
    /// Partition id within the topic.
    pub partition: i32,
    /// First offset to return.
    pub offset: i64,
    /// Most message-set bytes to return; the set may end mid-message.
    pub max_bytes: i32,
    /// Longest the broker may wait for `min_bytes` to arrive.
    pub max_wait_ms: i32,
    /// Fewest bytes worth answering with before `max_wait_ms` runs out.
    pub min_bytes: i32,
}

impl FetchRequest {
    /// Writes the body. Fails only if `topic` is longer than `u16::MAX` bytes.
    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), EncodeError> {
        put_string(buf, &self.topic)?;
        buf.put_i32(self.partition);
        buf.put_i64(self.offset);
        buf.put_i32(self.max_bytes);
        buf.put_i32(self.max_wait_ms);
        buf.put_i32(self.min_bytes);
        Ok(())
    }

    /// Reads the body.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self {
            topic: get_string(buf)?,
            partition: get_i32(buf)?,
            offset: get_i64(buf)?,
            max_bytes: get_i32(buf)?,
            max_wait_ms: get_i32(buf)?,
            min_bytes: get_i32(buf)?,
        })
    }
}

/// Messages from one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResponse {
    /// [`ErrorCode::None`] on success.
    pub error: ErrorCode,
    /// Offset of the next message to be written (the log end, since there
    /// is no replication).
    pub high_watermark: i64,
    /// Raw message set; may end in a partial message.
    pub message_set: Bytes,
}

impl FetchResponse {
    /// Bytes [`FetchResponse::encode_frame_prefix`] writes: frame length (4),
    /// correlation id (4), error (2), high watermark (8), set length (4).
    pub const FRAME_PREFIX_LEN: usize = 22;

    /// A failed response: `error`, high watermark `-1`, empty set.
    pub fn failed(error: ErrorCode) -> Self {
        Self {
            error,
            high_watermark: -1,
            message_set: Bytes::new(),
        }
    }

    /// Writes the body. Fails only if the set is longer than `i32::MAX` bytes.
    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), EncodeError> {
        self.error.encode(buf);
        buf.put_i64(self.high_watermark);
        put_message_set(buf, &self.message_set)
    }

    /// Reads the body. When `buf` is a [`Bytes`] or [`bytes::BytesMut`],
    /// `message_set` shares its memory.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self {
            error: ErrorCode::decode(buf)?,
            high_watermark: get_i64(buf)?,
            message_set: get_message_set(buf)?,
        })
    }

    /// Writes the start of a whole Fetch response frame, up to and including
    /// the message set's length: exactly [`Self::FRAME_PREFIX_LEN`] bytes.
    ///
    /// For the broker's zero-copy path: write this to the socket directly
    /// (not through [`crate::frame::frame_codec`], which would add a second
    /// length), then send `set_len` bytes of the segment file with
    /// `sendfile()`. The result is byte-for-byte what the codec would send
    /// for the same response.
    ///
    /// Writes nothing and fails if the frame would exceed
    /// [`MAX_FRAME_LEN`].
    pub fn encode_frame_prefix(
        buf: &mut impl BufMut,
        correlation_id: u32,
        error: ErrorCode,
        high_watermark: i64,
        set_len: usize,
    ) -> Result<(), EncodeError> {
        // Payload: everything after the 4-byte frame length.
        let payload_len = (Self::FRAME_PREFIX_LEN - 4).saturating_add(set_len);
        if payload_len > MAX_FRAME_LEN {
            return Err(EncodeError::FrameTooLarge { len: payload_len });
        }
        // Both fit: they are at most MAX_FRAME_LEN (16 MiB).
        let frame_len = u32::try_from(payload_len)
            .map_err(|_| EncodeError::FrameTooLarge { len: payload_len })?;
        let set_len_field =
            i32::try_from(set_len).map_err(|_| EncodeError::FrameTooLarge { len: payload_len })?;

        buf.put_u32(frame_len);
        ResponseHeader { correlation_id }.encode(buf);
        error.encode(buf);
        buf.put_i64(high_watermark);
        buf.put_i32(set_len_field);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;
    use tokio_util::codec::Encoder;

    use super::*;
    use crate::frame::frame_codec;

    fn request() -> FetchRequest {
        FetchRequest {
            topic: "chat".to_owned(),
            partition: 0,
            offset: 99,
            max_bytes: 1 << 20,
            max_wait_ms: 500,
            min_bytes: 1,
        }
    }

    #[test]
    fn request_round_trip() {
        let mut buf = Vec::new();
        request().encode(&mut buf).unwrap();
        assert_eq!(buf.len(), 6 + 4 + 8 + 4 + 4 + 4);
        let mut r = Bytes::from(buf);
        assert_eq!(FetchRequest::decode(&mut r), Ok(request()));
        assert!(r.is_empty());
    }

    #[test]
    fn request_truncated_fails() {
        let mut buf = Vec::new();
        request().encode(&mut buf).unwrap();
        buf.pop();
        assert!(FetchRequest::decode(&mut Bytes::from(buf)).is_err());
    }

    #[test]
    fn response_round_trip_with_set_last() {
        let resp = FetchResponse {
            error: ErrorCode::None,
            high_watermark: 10,
            message_set: Bytes::from_static(b"raw-set-bytes"),
        };
        let mut buf = Vec::new();
        resp.encode(&mut buf).unwrap();
        assert!(buf.ends_with(b"raw-set-bytes"));
        assert_eq!(FetchResponse::decode(&mut Bytes::from(buf)), Ok(resp));
    }

    #[test]
    fn failed_response_is_empty() {
        let resp = FetchResponse::failed(ErrorCode::OffsetOutOfRange);
        assert_eq!(resp.high_watermark, -1);
        assert!(resp.message_set.is_empty());
        let mut buf = Vec::new();
        resp.encode(&mut buf).unwrap();
        assert_eq!(FetchResponse::decode(&mut Bytes::from(buf)), Ok(resp));
    }

    #[test]
    fn frame_prefix_plus_set_equals_codec_output() {
        let set = Bytes::from_static(b"these bytes come from sendfile");
        let resp = FetchResponse {
            error: ErrorCode::None,
            high_watermark: 77,
            message_set: set.clone(),
        };
        let mut payload = BytesMut::new();
        ResponseHeader { correlation_id: 5 }.encode(&mut payload);
        resp.encode(&mut payload).unwrap();
        let mut via_codec = BytesMut::new();
        frame_codec()
            .encode(payload.freeze(), &mut via_codec)
            .unwrap();

        let mut zero_copy = BytesMut::new();
        FetchResponse::encode_frame_prefix(&mut zero_copy, 5, ErrorCode::None, 77, set.len())
            .unwrap();
        assert_eq!(zero_copy.len(), FetchResponse::FRAME_PREFIX_LEN);
        zero_copy.extend_from_slice(&set);
        assert_eq!(zero_copy, via_codec);
    }

    #[test]
    fn frame_prefix_refuses_oversized_set() {
        let mut buf = BytesMut::new();
        let too_big = MAX_FRAME_LEN - (FetchResponse::FRAME_PREFIX_LEN - 4) + 1;
        assert!(matches!(
            FetchResponse::encode_frame_prefix(&mut buf, 1, ErrorCode::None, 0, too_big),
            Err(EncodeError::FrameTooLarge { .. })
        ));
        assert!(buf.is_empty());
        let just_fits = too_big - 1;
        assert!(
            FetchResponse::encode_frame_prefix(&mut buf, 1, ErrorCode::None, 0, just_fits).is_ok()
        );
    }
}
