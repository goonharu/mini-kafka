//! Storage errors (storage contract §11) and their protocol error codes.

use std::error::Error;
use std::fmt;
use std::io;

/// Boxed error from the offset stamper (see [`crate::OffsetStamper`]).
///
/// Becomes `mk_protocol::DecodeError` once the protocol codec is merged and
/// the real `assign_offsets` replaces the stamper seam.
pub type StampError = Box<dyn Error + Send + Sync>;

/// Everything a storage call can fail with.
#[derive(Debug)]
pub enum StorageError {
    /// The requested offset is not in `log_start_offset..=high_watermark`.
    OffsetOutOfRange {
        /// Offset the caller asked for.
        requested: i64,
        /// Earliest offset still in the log.
        start: i64,
        /// The high watermark (next offset to be written).
        end: i64,
    },
    /// A produced message set failed validation (CRC, `size`, `magic`, or a
    /// partial message).
    CorruptMessage(StampError),
    /// One message is larger than `max_message_bytes`.
    MessageTooLarge {
        /// The message's size including its 12-byte header.
        size: u64,
        /// The configured maximum.
        max: u64,
    },
    /// The log configuration is unusable.
    InvalidConfig(String),
    /// A topic name or partition number that cannot be a partition directory
    /// (`<topic>-<partition>`, §2).
    InvalidName(String),
    /// The partition directory already holds segments; reopening them needs
    /// crash recovery (§9), which arrives in milestone M3.
    RecoveryNotSupported(String),
    /// A file operation failed.
    Io(io::Error),
}

impl StorageError {
    /// The protocol error code the broker should answer with (protocol §9).
    pub fn error_code(&self) -> i16 {
        match self {
            StorageError::OffsetOutOfRange { .. } => 1,
            StorageError::CorruptMessage(_) => 2,
            StorageError::MessageTooLarge { .. } => 10,
            StorageError::InvalidConfig(_)
            | StorageError::InvalidName(_)
            | StorageError::RecoveryNotSupported(_)
            | StorageError::Io(_) => -1,
        }
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StorageError::OffsetOutOfRange {
                requested,
                start,
                end,
            } => write!(f, "offset {requested} out of range {start}..={end}"),
            StorageError::CorruptMessage(e) => write!(f, "corrupt message: {e}"),
            StorageError::MessageTooLarge { size, max } => {
                write!(f, "message of {size} bytes exceeds max {max}")
            }
            StorageError::InvalidConfig(msg) => write!(f, "invalid log config: {msg}"),
            StorageError::InvalidName(msg) => write!(f, "invalid name: {msg}"),
            StorageError::RecoveryNotSupported(msg) => {
                write!(f, "existing log needs recovery (not built yet): {msg}")
            }
            StorageError::Io(e) => write!(f, "storage I/O error: {e}"),
        }
    }
}

impl Error for StorageError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            StorageError::CorruptMessage(e) => Some(e.as_ref()),
            StorageError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for StorageError {
    fn from(e: io::Error) -> StorageError {
        StorageError::Io(e)
    }
}

/// Result type of `mk-storage`.
pub type Result<T> = std::result::Result<T, StorageError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_codes_match_protocol() {
        let cases = [
            (
                StorageError::OffsetOutOfRange {
                    requested: 9,
                    start: 0,
                    end: 5,
                },
                1,
            ),
            (StorageError::CorruptMessage("bad crc".into()), 2),
            (StorageError::MessageTooLarge { size: 2, max: 1 }, 10),
            (StorageError::InvalidConfig("x".into()), -1),
            (StorageError::InvalidName("x".into()), -1),
            (StorageError::RecoveryNotSupported("x".into()), -1),
            (StorageError::Io(io::Error::other("disk")), -1),
        ];
        for (err, code) in cases {
            assert_eq!(err.error_code(), code, "{err}");
        }
    }

    #[test]
    fn display_and_source() {
        let err = StorageError::from(io::Error::other("disk gone"));
        assert_eq!(err.to_string(), "storage I/O error: disk gone");
        assert!(err.source().is_some());
        let err = StorageError::OffsetOutOfRange {
            requested: 9,
            start: 0,
            end: 5,
        };
        assert_eq!(err.to_string(), "offset 9 out of range 0..=5");
        assert!(err.source().is_none());
    }
}
