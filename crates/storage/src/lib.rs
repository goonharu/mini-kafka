//! `mk-storage`: the broker's on-disk commit log, one log per topic-partition.
//!
//! Built against the M0 draft `docs/contracts/storage.md` (not yet decided).
//! Unix-only: positional file I/O comes from `std::os::unix::fs::FileExt`
//! (Linux containers and macOS laptops, P5).
//!
//! Public API so far (§11): [`LogManager`] (one per broker) handing out a
//! [`Log`] per topic-partition, with [`Log::append`] and [`Log::read`];
//! [`ReadSlice`], [`AppendInfo`], [`LogConfig`], [`StorageError`] and
//! [`validate_topic_name`], plus the new-data notifier [`Log::subscribe`].
//! `Log::append` validates and stamps offsets with
//! `mk_protocol::assign_offsets` (D4). Retention and recovery come later.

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
        reason = "Log::open (reopen at startup) calls it in the next step"
    )
)]
mod recover;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "open(), path() and read_at() are for crash recovery and retention (M3); only tests call them now"
    )
)]
mod segment;
#[cfg(test)]
mod testing;

pub use config::LogConfig;
pub use error::{Result, StorageError};
pub use log::{AppendInfo, Log, ReadSlice};
pub use log_manager::{LogManager, MAX_TOPIC_NAME_LEN, validate_topic_name};
