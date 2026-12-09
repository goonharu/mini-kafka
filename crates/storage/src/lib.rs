//! `mk-storage`: the broker's on-disk commit log, one log per topic-partition.
//!
//! Built against the M0 draft `docs/contracts/storage.md` (not yet decided).
//! Unix-only: positional file I/O comes from `std::os::unix::fs::FileExt`
//! (Linux containers and macOS laptops, P5).
//!
//! Public API so far (§11): [`LogManager`] (one per broker) handing out a
//! [`Log`] per topic-partition, with [`Log::append`] and [`Log::read`];
//! [`ReadSlice`], [`AppendInfo`], [`LogConfig`], [`StorageError`] and
//! [`validate_topic_name`]. Retention, recovery and the new-data notifier
//! come later.

mod config;
mod error;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "open(), path() and inspection helpers are for crash recovery and retention (M3); only tests call them now"
    )
)]
mod index;
mod log;
mod log_manager;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "open(), path() and read_at() are for crash recovery and retention (M3); only tests call them now"
    )
)]
mod segment;
mod stamp;

pub use config::LogConfig;
pub use error::{Result, StampError, StorageError};
pub use log::{AppendInfo, Log, ReadSlice};
pub use log_manager::{LogManager, MAX_TOPIC_NAME_LEN, validate_topic_name};
pub use stamp::OffsetStamper;
