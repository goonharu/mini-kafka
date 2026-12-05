//! Mini Kafka wire protocol.
//!
//! Implements the contract in `docs/contracts/protocol.md`. That contract is
//! still a draft: no D# in `docs/DECISIONS.md` covers it yet.

pub mod api;
pub mod error;
pub mod error_code;
pub mod frame;
pub mod header;
pub mod message;
pub mod primitive;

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
