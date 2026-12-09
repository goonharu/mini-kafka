//! Request and response headers (contract section 3).
//!
//! ```text
//! request  = api_key:u16  api_version:u16  correlation_id:u32  client_id:string  body
//! response = correlation_id:u32  body
//! ```
//!
//! The broker answers requests on one connection in arrival order, so a
//! response does not repeat the `api_key`: the client knows it from its own
//! request, and `correlation_id` is a sanity check.

use bytes::{Buf, BufMut};

use crate::error::{DecodeError, EncodeError};
use crate::primitive::{get_string, get_u16, get_u32, put_string};

/// Which API a request calls. Numbers match Kafka's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum ApiKey {
    /// Append a message set to a partition.
    Produce = 0,
    /// Read a message set from a partition, long-polling if needed.
    Fetch = 1,
    /// Look up the earliest or latest offset of a partition.
    ListOffsets = 2,
    /// List brokers, topics and partition leaders.
    Metadata = 3,
    /// Create a topic with a fixed number of partitions.
    CreateTopic = 19,
}

impl From<ApiKey> for u16 {
    fn from(key: ApiKey) -> Self {
        key as u16
    }
}

impl TryFrom<u16> for ApiKey {
    type Error = DecodeError;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Produce),
            1 => Ok(Self::Fetch),
            2 => Ok(Self::ListOffsets),
            3 => Ok(Self::Metadata),
            19 => Ok(Self::CreateTopic),
            other => Err(DecodeError::UnknownApiKey(other)),
        }
    }
}

/// The header at the start of every request payload.
///
/// `api_version` is kept as received: whether a `(api_key, api_version)` pair
/// is supported is checked when the body is decoded, since that is where the
/// version selects a layout (contract section 10).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestHeader {
    /// Which API this request calls.
    pub api_key: ApiKey,
    /// Version of that API's request and response layout.
    pub api_version: u16,
    /// Chosen by the client; echoed in the response.
    pub correlation_id: u32,
    /// Free-form client name, for broker logs.
    pub client_id: String,
}

impl RequestHeader {
    /// Writes the header. Fails only if `client_id` is longer than `u16::MAX` bytes.
    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), EncodeError> {
        // Check the only fallible field first so nothing is written on error.
        if self.client_id.len() > usize::from(u16::MAX) {
            return Err(EncodeError::StringTooLong {
                len: self.client_id.len(),
            });
        }
        buf.put_u16(self.api_key.into());
        buf.put_u16(self.api_version);
        buf.put_u32(self.correlation_id);
        put_string(buf, &self.client_id)
    }

    /// Reads a header, leaving `buf` at the start of the body.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        let api_key = ApiKey::try_from(get_u16(buf)?)?;
        let api_version = get_u16(buf)?;
        let correlation_id = get_u32(buf)?;
        let client_id = get_string(buf)?;
        Ok(Self {
            api_key,
            api_version,
            correlation_id,
            client_id,
        })
    }
}

/// The header at the start of every response payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResponseHeader {
    /// Copied from the request this response answers.
    pub correlation_id: u32,
}

impl ResponseHeader {
    /// Writes the header.
    pub fn encode(&self, buf: &mut impl BufMut) {
        buf.put_u32(self.correlation_id);
    }

    /// Reads a header, leaving `buf` at the start of the body.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self {
            correlation_id: get_u32(buf)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn produce_header() -> RequestHeader {
        RequestHeader {
            api_key: ApiKey::Produce,
            api_version: 0,
            correlation_id: 7,
            client_id: "mk".to_owned(),
        }
    }

    #[test]
    fn api_key_numbers_match_kafka() {
        assert_eq!(u16::from(ApiKey::Produce), 0);
        assert_eq!(u16::from(ApiKey::Fetch), 1);
        assert_eq!(u16::from(ApiKey::ListOffsets), 2);
        assert_eq!(u16::from(ApiKey::Metadata), 3);
        assert_eq!(u16::from(ApiKey::CreateTopic), 19);
    }

    #[test]
    fn api_key_round_trips_and_rejects_unknown() {
        for key in [
            ApiKey::Produce,
            ApiKey::Fetch,
            ApiKey::ListOffsets,
            ApiKey::Metadata,
            ApiKey::CreateTopic,
        ] {
            assert_eq!(ApiKey::try_from(u16::from(key)), Ok(key));
        }
        assert_eq!(ApiKey::try_from(18), Err(DecodeError::UnknownApiKey(18)));
    }

    #[test]
    fn request_header_layout() {
        let mut buf = Vec::new();
        produce_header().encode(&mut buf).unwrap();
        assert_eq!(buf, [0, 0, 0, 0, 0, 0, 0, 7, 0, 2, b'm', b'k']);
    }

    #[test]
    fn request_header_round_trip_leaves_body() {
        let mut buf = Vec::new();
        let header = produce_header();
        header.encode(&mut buf).unwrap();
        buf.extend_from_slice(b"body");
        let mut r = Bytes::from(buf);
        assert_eq!(RequestHeader::decode(&mut r), Ok(header));
        assert_eq!(&r[..], b"body");
    }

    #[test]
    fn request_header_with_unknown_api_key_fails() {
        let mut r = Bytes::from_static(&[0, 99, 0, 0, 0, 0, 0, 1, 0, 0]);
        assert_eq!(
            RequestHeader::decode(&mut r),
            Err(DecodeError::UnknownApiKey(99))
        );
    }

    #[test]
    fn request_header_truncated_fails() {
        let mut r = Bytes::from_static(&[0, 1, 0, 0, 0]);
        assert!(matches!(
            RequestHeader::decode(&mut r),
            Err(DecodeError::UnexpectedEof { .. })
        ));
    }

    #[test]
    fn request_header_with_huge_client_id_writes_nothing() {
        let header = RequestHeader {
            client_id: "x".repeat(70_000),
            ..produce_header()
        };
        let mut buf = Vec::new();
        assert_eq!(
            header.encode(&mut buf),
            Err(EncodeError::StringTooLong { len: 70_000 })
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn response_header_round_trip_leaves_body() {
        let mut buf = Vec::new();
        let header = ResponseHeader {
            correlation_id: 0xDEAD_BEEF,
        };
        header.encode(&mut buf);
        assert_eq!(buf, [0xDE, 0xAD, 0xBE, 0xEF]);
        buf.push(1);
        let mut r = Bytes::from(buf);
        assert_eq!(ResponseHeader::decode(&mut r), Ok(header));
        assert_eq!(&r[..], &[1]);
    }

    #[test]
    fn response_header_truncated_fails() {
        let mut r = Bytes::from_static(&[0, 0]);
        assert!(ResponseHeader::decode(&mut r).is_err());
    }
}
