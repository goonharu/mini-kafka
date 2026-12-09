//! Mini Kafka broker: serves partition logs from `mk-storage` over the wire
//! protocol and registers itself in etcd (D11, D12).
//!
//! The binary (`main.rs`) only parses settings and starts the pieces here, so
//! tests can drive them without a process.

pub mod broker_id;
pub mod cluster;
pub mod config;
pub mod dispatch;
pub mod error;
pub mod partitions;
pub mod registry;
pub mod server;

pub use config::{Args, Config};
pub use error::{BrokerError, Result};
