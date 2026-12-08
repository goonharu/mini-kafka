//! Whole requests and responses: header plus body, with version checks
//! (contract sections 3 and 10).
//!
//! A frame payload from [`crate::frame::frame_codec`] holds exactly one
//! request or response. Every API is v0. Any change to a request or response
//! layout needs a new version and a new D#: fixed-layout binary has no field
//! tags, so nothing can be added compatibly (DDIA, Encoding and Evolution).
//!
//! Decode errors here are protocol errors: the broker closes the connection
//! rather than answering (contract sections 9 and 10, open question 8).

use bytes::{Buf, BufMut, BytesMut};

use crate::api::create_topic::{CreateTopicRequest, CreateTopicResponse};
use crate::api::fetch::{FetchRequest, FetchResponse};
use crate::api::list_offsets::{ListOffsetsRequest, ListOffsetsResponse};
use crate::api::metadata::{MetadataRequest, MetadataResponse};
use crate::api::produce::{ProduceRequest, ProduceResponse};
use crate::error::{DecodeError, EncodeError};
use crate::header::{ApiKey, RequestHeader, ResponseHeader};

/// The one version every API has today.
pub const API_VERSION: u16 = 0;

/// Fails unless nothing is left in `buf`.
fn expect_end(buf: &impl Buf) -> Result<(), DecodeError> {
    match buf.remaining() {
        0 => Ok(()),
        len => Err(DecodeError::TrailingBytes { len }),
    }
}

/// Any request body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// api_key 0.
    Produce(ProduceRequest),
    /// api_key 1.
    Fetch(FetchRequest),
    /// api_key 2.
    ListOffsets(ListOffsetsRequest),
    /// api_key 3.
    Metadata(MetadataRequest),
    /// api_key 19.
    CreateTopic(CreateTopicRequest),
}

impl Request {
    /// The API this request calls.
    pub fn api_key(&self) -> ApiKey {
        match self {
            Self::Produce(_) => ApiKey::Produce,
            Self::Fetch(_) => ApiKey::Fetch,
            Self::ListOffsets(_) => ApiKey::ListOffsets,
            Self::Metadata(_) => ApiKey::Metadata,
            Self::CreateTopic(_) => ApiKey::CreateTopic,
        }
    }

    /// Writes a whole request payload: a header built from this body's
    /// `api_key` and [`API_VERSION`], then the body.
    ///
    /// Building the header here means it cannot name a different API than
    /// the body. Callers discard the buffer on error.
    pub fn encode(
        &self,
        correlation_id: u32,
        client_id: &str,
        buf: &mut impl BufMut,
    ) -> Result<(), EncodeError> {
        RequestHeader {
            api_key: self.api_key(),
            api_version: API_VERSION,
            correlation_id,
            client_id: client_id.to_owned(),
        }
        .encode(buf)?;
        match self {
            Self::Produce(body) => body.encode(buf),
            Self::Fetch(body) => body.encode(buf),
            Self::ListOffsets(body) => body.encode(buf),
            Self::Metadata(body) => body.encode(buf),
            Self::CreateTopic(body) => body.encode(buf),
        }
    }

    /// Reads a whole request payload.
    ///
    /// Fails on an unknown `api_key`, an unsupported `api_version`, a
    /// malformed body or bytes left after the body. Takes the [`BytesMut`]
    /// the frame codec yields, so a Produce message set stays mutable.
    pub fn decode(mut frame: BytesMut) -> Result<(RequestHeader, Self), DecodeError> {
        let header = RequestHeader::decode(&mut frame)?;
        if header.api_version != API_VERSION {
            return Err(DecodeError::UnsupportedVersion {
                api_key: header.api_key,
                version: header.api_version,
            });
        }
        let body = match header.api_key {
            ApiKey::Produce => Self::Produce(ProduceRequest::decode(&mut frame)?),
            ApiKey::Fetch => Self::Fetch(FetchRequest::decode(&mut frame)?),
            ApiKey::ListOffsets => Self::ListOffsets(ListOffsetsRequest::decode(&mut frame)?),
            ApiKey::Metadata => Self::Metadata(MetadataRequest::decode(&mut frame)?),
            ApiKey::CreateTopic => Self::CreateTopic(CreateTopicRequest::decode(&mut frame)?),
        };
        expect_end(&frame)?;
        Ok((header, body))
    }
}

/// Any response body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    /// Answers [`Request::Produce`].
    Produce(ProduceResponse),
    /// Answers [`Request::Fetch`].
    Fetch(FetchResponse),
    /// Answers [`Request::ListOffsets`].
    ListOffsets(ListOffsetsResponse),
    /// Answers [`Request::Metadata`].
    Metadata(MetadataResponse),
    /// Answers [`Request::CreateTopic`].
    CreateTopic(CreateTopicResponse),
}

impl Response {
    /// The API of the request this response answers.
    pub fn api_key(&self) -> ApiKey {
        match self {
            Self::Produce(_) => ApiKey::Produce,
            Self::Fetch(_) => ApiKey::Fetch,
            Self::ListOffsets(_) => ApiKey::ListOffsets,
            Self::Metadata(_) => ApiKey::Metadata,
            Self::CreateTopic(_) => ApiKey::CreateTopic,
        }
    }

    /// Writes a whole response payload: header, then body. Callers discard
    /// the buffer on error.
    pub fn encode(&self, correlation_id: u32, buf: &mut impl BufMut) -> Result<(), EncodeError> {
        ResponseHeader { correlation_id }.encode(buf);
        match self {
            Self::Produce(body) => {
                body.encode(buf);
                Ok(())
            }
            Self::Fetch(body) => body.encode(buf),
            Self::ListOffsets(body) => {
                body.encode(buf);
                Ok(())
            }
            Self::Metadata(body) => body.encode(buf),
            Self::CreateTopic(body) => {
                body.encode(buf);
                Ok(())
            }
        }
    }

    /// Reads a whole response payload. A response does not carry its
    /// `api_key`, so the caller passes the one from its own request.
    ///
    /// Fails on a malformed body or bytes left after it. A Fetch message set
    /// shares `frame`'s memory.
    pub fn decode(
        api_key: ApiKey,
        mut frame: impl Buf,
    ) -> Result<(ResponseHeader, Self), DecodeError> {
        let header = ResponseHeader::decode(&mut frame)?;
        let body = match api_key {
            ApiKey::Produce => Self::Produce(ProduceResponse::decode(&mut frame)?),
            ApiKey::Fetch => Self::Fetch(FetchResponse::decode(&mut frame)?),
            ApiKey::ListOffsets => Self::ListOffsets(ListOffsetsResponse::decode(&mut frame)?),
            ApiKey::Metadata => Self::Metadata(MetadataResponse::decode(&mut frame)?),
            ApiKey::CreateTopic => Self::CreateTopic(CreateTopicResponse::decode(&mut frame)?),
        };
        expect_end(&frame)?;
        Ok((header, body))
    }
}

macro_rules! impl_from_body {
    ($enum:ident :: $variant:ident ($body:ty)) => {
        impl From<$body> for $enum {
            fn from(body: $body) -> Self {
                Self::$variant(body)
            }
        }
    };
}

impl_from_body!(Request::Produce(ProduceRequest));
impl_from_body!(Request::Fetch(FetchRequest));
impl_from_body!(Request::ListOffsets(ListOffsetsRequest));
impl_from_body!(Request::Metadata(MetadataRequest));
impl_from_body!(Request::CreateTopic(CreateTopicRequest));
impl_from_body!(Response::Produce(ProduceResponse));
impl_from_body!(Response::Fetch(FetchResponse));
impl_from_body!(Response::ListOffsets(ListOffsetsResponse));
impl_from_body!(Response::Metadata(MetadataResponse));
impl_from_body!(Response::CreateTopic(CreateTopicResponse));

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::api::metadata::{BrokerMetadata, PartitionMetadata, TopicMetadata};
    use crate::error_code::ErrorCode;

    fn requests() -> Vec<Request> {
        vec![
            ProduceRequest {
                topic: "chat".to_owned(),
                partition: 0,
                message_set: BytesMut::from(&b"opaque"[..]),
            }
            .into(),
            FetchRequest {
                topic: "chat".to_owned(),
                partition: 1,
                offset: 5,
                max_bytes: 4096,
                max_wait_ms: 100,
                min_bytes: 1,
            }
            .into(),
            ListOffsetsRequest {
                topic: "chat".to_owned(),
                partition: 2,
                time: ListOffsetsRequest::LATEST,
            }
            .into(),
            MetadataRequest {
                topics: vec!["chat".to_owned()],
            }
            .into(),
            CreateTopicRequest {
                topic: "chat".to_owned(),
                partitions: 3,
            }
            .into(),
        ]
    }

    fn responses() -> Vec<Response> {
        vec![
            ProduceResponse {
                error: ErrorCode::None,
                base_offset: 3,
            }
            .into(),
            FetchResponse {
                error: ErrorCode::None,
                high_watermark: 9,
                message_set: Bytes::from_static(b"set"),
            }
            .into(),
            ListOffsetsResponse::failed(ErrorCode::UnknownTopicOrPartition).into(),
            MetadataResponse {
                brokers: vec![BrokerMetadata {
                    id: 1,
                    host: "b1".to_owned(),
                    port: 9092,
                }],
                topics: vec![TopicMetadata {
                    name: "chat".to_owned(),
                    partitions: vec![PartitionMetadata { id: 0, leader: 1 }],
                }],
            }
            .into(),
            CreateTopicResponse {
                error: ErrorCode::TopicAlreadyExists,
            }
            .into(),
        ]
    }

    #[test]
    fn every_request_round_trips_with_matching_header() {
        for (i, req) in requests().into_iter().enumerate() {
            let correlation_id = u32::try_from(i).unwrap();
            let mut buf = BytesMut::new();
            req.encode(correlation_id, "test", &mut buf).unwrap();
            let (header, got) = Request::decode(buf).unwrap();
            assert_eq!(header.api_key, req.api_key());
            assert_eq!(header.api_version, API_VERSION);
            assert_eq!(header.correlation_id, correlation_id);
            assert_eq!(header.client_id, "test");
            assert_eq!(got, req);
        }
    }

    #[test]
    fn every_response_round_trips() {
        for resp in responses() {
            let mut buf = BytesMut::new();
            resp.encode(42, &mut buf).unwrap();
            let (header, got) = Response::decode(resp.api_key(), buf).unwrap();
            assert_eq!(header.correlation_id, 42);
            assert_eq!(got, resp);
        }
    }

    #[test]
    fn unsupported_version_is_rejected() {
        let mut buf = BytesMut::new();
        RequestHeader {
            api_key: ApiKey::Fetch,
            api_version: 1,
            correlation_id: 0,
            client_id: String::new(),
        }
        .encode(&mut buf)
        .unwrap();
        assert_eq!(
            Request::decode(buf),
            Err(DecodeError::UnsupportedVersion {
                api_key: ApiKey::Fetch,
                version: 1
            })
        );
    }

    #[test]
    fn unknown_api_key_is_rejected() {
        let buf = BytesMut::from(&[0, 42, 0, 0, 0, 0, 0, 0, 0, 0][..]);
        assert_eq!(Request::decode(buf), Err(DecodeError::UnknownApiKey(42)));
    }

    #[test]
    fn trailing_bytes_are_rejected_both_ways() {
        let mut buf = BytesMut::new();
        Request::from(MetadataRequest::default())
            .encode(1, "c", &mut buf)
            .unwrap();
        buf.extend_from_slice(&[0xAB]);
        assert_eq!(
            Request::decode(buf),
            Err(DecodeError::TrailingBytes { len: 1 })
        );

        let mut buf = BytesMut::new();
        Response::from(ProduceResponse::failed(ErrorCode::Unknown))
            .encode(1, &mut buf)
            .unwrap();
        buf.extend_from_slice(&[0, 0]);
        assert_eq!(
            Response::decode(ApiKey::Produce, buf),
            Err(DecodeError::TrailingBytes { len: 2 })
        );
    }

    #[test]
    fn response_decoded_as_wrong_api_fails() {
        // A Produce response read as Metadata: the bytes do not fit.
        let mut buf = BytesMut::new();
        Response::from(ProduceResponse {
            error: ErrorCode::None,
            base_offset: 0x0000_0001_0000_0000,
        })
        .encode(1, &mut buf)
        .unwrap();
        assert!(Response::decode(ApiKey::Metadata, buf).is_err());
    }

    #[test]
    fn produce_set_stays_mutable_through_dispatch() {
        let mut buf = BytesMut::new();
        requests()[0].encode(0, "p", &mut buf).unwrap();
        let (_, req) = Request::decode(buf).unwrap();
        let Request::Produce(mut produce) = req else {
            panic!("expected Produce");
        };
        produce.message_set[0] = b'O';
        assert_eq!(&produce.message_set[..], b"Opaque");
    }

    #[test]
    fn api_keys_follow_variants() {
        let keys: Vec<ApiKey> = requests().iter().map(Request::api_key).collect();
        let resp_keys: Vec<ApiKey> = responses().iter().map(Response::api_key).collect();
        assert_eq!(
            keys,
            [
                ApiKey::Produce,
                ApiKey::Fetch,
                ApiKey::ListOffsets,
                ApiKey::Metadata,
                ApiKey::CreateTopic
            ]
        );
        assert_eq!(keys, resp_keys);
    }

    #[test]
    fn fetch_response_set_shares_frame_memory() {
        let mut buf = BytesMut::new();
        responses()[1].encode(0, &mut buf).unwrap();
        let frame = buf.freeze();
        let set_ptr = frame[frame.len() - 3..].as_ptr();
        let (_, resp) = Response::decode(ApiKey::Fetch, frame).unwrap();
        let Response::Fetch(fetch) = resp else {
            panic!("expected Fetch");
        };
        assert_eq!(fetch.message_set.as_ptr(), set_ptr);
    }
}
