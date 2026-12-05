//! ListOffsets, api_key 2 (contract section 8).
//!
//! ```text
//! request:  topic:string  partition:i32  time:i64      -1 = latest, -2 = earliest
//! response: error:i16  offset:i64
//! ```
//!
//! Only the two special `time` values are supported in v0; any other needs a
//! time index the broker does not keep, and gets [`ErrorCode::Unknown`].

use bytes::{Buf, BufMut};

use crate::error::{DecodeError, EncodeError};
use crate::error_code::ErrorCode;
use crate::primitive::{get_i32, get_i64, get_string, put_string};

/// Look up the earliest or latest offset of one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsRequest {
    /// Topic name.
    pub topic: String,
    /// Partition id within the topic.
    pub partition: i32,
    /// [`ListOffsetsRequest::LATEST`] or [`ListOffsetsRequest::EARLIEST`].
    pub time: i64,
}

impl ListOffsetsRequest {
    /// `time` value asking for the high watermark (next offset to be written).
    pub const LATEST: i64 = -1;
    /// `time` value asking for the first offset still on disk after retention.
    pub const EARLIEST: i64 = -2;

    /// Writes the body. Fails only if `topic` is longer than `u16::MAX` bytes.
    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), EncodeError> {
        put_string(buf, &self.topic)?;
        buf.put_i32(self.partition);
        buf.put_i64(self.time);
        Ok(())
    }

    /// Reads the body.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self {
            topic: get_string(buf)?,
            partition: get_i32(buf)?,
            time: get_i64(buf)?,
        })
    }
}

/// The offset a ListOffsets request asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListOffsetsResponse {
    /// [`ErrorCode::None`] on success.
    pub error: ErrorCode,
    /// The requested offset; `-1` on error.
    pub offset: i64,
}

impl ListOffsetsResponse {
    /// A failed response: `error` with `offset` `-1`.
    pub fn failed(error: ErrorCode) -> Self {
        Self { error, offset: -1 }
    }

    /// Writes the body.
    pub fn encode(&self, buf: &mut impl BufMut) {
        self.error.encode(buf);
        buf.put_i64(self.offset);
    }

    /// Reads the body.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self {
            error: ErrorCode::decode(buf)?,
            offset: get_i64(buf)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn special_times_match_kafka() {
        assert_eq!(ListOffsetsRequest::LATEST, -1);
        assert_eq!(ListOffsetsRequest::EARLIEST, -2);
    }

    #[test]
    fn request_round_trip() {
        let req = ListOffsetsRequest {
            topic: "chat".to_owned(),
            partition: 1,
            time: ListOffsetsRequest::EARLIEST,
        };
        let mut buf = Vec::new();
        req.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), 6 + 4 + 8);
        let mut r = Bytes::from(buf);
        assert_eq!(ListOffsetsRequest::decode(&mut r), Ok(req));
        assert!(r.is_empty());
        assert!(ListOffsetsRequest::decode(&mut Bytes::from_static(&[0, 1])).is_err());
    }

    #[test]
    fn response_round_trip_and_failed() {
        for resp in [
            ListOffsetsResponse {
                error: ErrorCode::None,
                offset: 512,
            },
            ListOffsetsResponse::failed(ErrorCode::NotLeaderForPartition),
        ] {
            let mut buf = Vec::new();
            resp.encode(&mut buf);
            assert_eq!(ListOffsetsResponse::decode(&mut Bytes::from(buf)), Ok(resp));
        }
        assert_eq!(ListOffsetsResponse::failed(ErrorCode::Unknown).offset, -1);
    }
}
