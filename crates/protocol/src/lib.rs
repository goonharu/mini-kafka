//! Mini Kafka wire protocol.
//!
//! Implements the contract in `docs/contracts/protocol.md`. That contract is
//! still a draft: no D# in `docs/DECISIONS.md` covers it yet.
//!
//! # How the pieces fit
//!
//! - **Framing:** wrap a TCP stream in
//!   `tokio_util::codec::Framed::new(stream, frame_codec())`. Each item is
//!   one frame payload.
//! - **Broker:** [`Request::decode`] a payload; answer with
//!   [`Response::encode`] and the request's `correlation_id`, in arrival
//!   order. On a decode error, close the connection. For Produce, run
//!   [`assign_offsets`] on the mutable message set, then append it as-is;
//!   the byte ranges it returns locate each message for the offset index.
//!   For Fetch, write [`FetchResponse::encode_frame_prefix`] and `sendfile()`
//!   the set. For CreateTopic, run [`CreateTopicRequest::validate`] before
//!   touching etcd.
//! - **Client:** [`Request::encode`] with a fresh `correlation_id`;
//!   [`Response::decode`] the reply with the request's [`ApiKey`] and check
//!   the id. Build message sets with [`encode_message_set`]; read fetched
//!   ones with [`decode_message_set`], which drops a partial last message.

pub mod api;
pub mod error;
pub mod error_code;
pub mod frame;
pub mod header;
pub mod message;
pub mod primitive;
pub mod rpc;

pub use api::create_topic::{CreateTopicRequest, CreateTopicResponse};
pub use api::fetch::{FetchRequest, FetchResponse};
pub use api::list_offsets::{ListOffsetsRequest, ListOffsetsResponse};
pub use api::metadata::{
    BrokerMetadata, MetadataRequest, MetadataResponse, PartitionMetadata, TopicMetadata,
};
pub use api::produce::{ProduceRequest, ProduceResponse};
pub use error::{DecodeError, EncodeError};
pub use error_code::ErrorCode;
pub use frame::{MAX_FRAME_LEN, frame_codec};
pub use header::{ApiKey, RequestHeader, ResponseHeader};
pub use message::{Message, assign_offsets, decode_message_set, encode_message_set};
pub use rpc::{API_VERSION, Request, Response};
