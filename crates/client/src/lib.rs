//! Mini Kafka client library (D7).
//!
//! Shared by every client: [`conn`] (one framed connection to one broker),
//! [`metadata`] (the metadata cache) and [`error`] (the one [`ClientError`]).
//! The producer lives in [`producer`] (Track 3); the consumer and group code
//! are Track 2's.

pub mod conn;
pub mod error;
#[cfg(feature = "group")]
pub mod group;
pub mod metadata;
pub mod producer;

pub use conn::Connection;
pub use error::{ClientError, Result};
pub use metadata::Cluster;
pub use producer::{Delivery, Producer, ProducerConfig, Record, RecordMetadata};
