//! Mini Kafka client library.
//!
//! Follows the draft `docs/contracts/client.md` (no D# yet). Only the
//! producer exists so far. The shared files that draft proposes (`conn.rs`,
//! `metadata.rs`, `error.rs`) wait for the group's decision, so the producer
//! keeps private versions of them inside [`producer`].

pub mod producer;

pub use producer::{Delivery, Producer, ProducerConfig, ProducerError, Record, RecordMetadata};
