//! Mini Kafka wire protocol.
//!
//! Implements the contract in `docs/contracts/protocol.md`. That contract is
//! still a draft: no D# in `docs/DECISIONS.md` covers it yet.

pub mod error;
pub mod primitive;

pub use error::{DecodeError, EncodeError};
