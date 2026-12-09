//! The one error type of `mk-client` (D7, client contract section 4).
//!
//! Shared by the producer, the consumer and the group code. It is `Clone`, so
//! one failed request can fail every record of its batch, and
//! `#[non_exhaustive]`, so adding a variant never breaks a caller's `match`.

use std::error::Error;
use std::fmt;
use std::io;
use std::sync::Arc;

use mk_protocol::{DecodeError, EncodeError, ErrorCode};

/// Shorthand for results whose error is [`ClientError`].
pub type Result<T> = std::result::Result<T, ClientError>;

/// Why a client call, or the delivery of a record, failed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ClientError {
    /// Connecting, reading or writing failed.
    Io(Arc<io::Error>),
    /// No response within the request timeout.
    Timeout,
    /// The broker closed the connection.
    ConnectionClosed,
    /// The broker answered with an error code.
    Broker(ErrorCode),
    /// A request could not be encoded.
    Encode(EncodeError),
    /// A response could not be decoded.
    Decode(DecodeError),
    /// The response's correlation id is not the request's.
    CorrelationMismatch {
        /// Id the request was sent with.
        expected: u32,
        /// Id the response carried.
        got: u32,
    },
    /// The response body is for a different API than the request.
    UnexpectedResponse,
    /// No bootstrap or known broker answered a metadata request.
    NoBrokerAvailable,
    /// The topic is not in the metadata, even after a refresh.
    UnknownTopic(String),
    /// The topic has no such partition.
    UnknownPartition {
        /// Topic asked for.
        topic: String,
        /// Partition asked for.
        partition: i32,
    },
    /// One record, encoded whole, is bigger than the producer's
    /// `max_message_bytes` (D6).
    RecordTooLarge {
        /// Encoded size of the record.
        size: usize,
        /// The limit it exceeds.
        max: usize,
    },
    /// The producer's background task has stopped.
    Closed,
    /// An etcd request failed or a lease was lost (group code). It holds the
    /// cause without naming `etcd-client`'s type, so it exists in every build,
    /// with or without the `group` feature (D7).
    Etcd(Arc<dyn Error + Send + Sync>),
    /// A guarded commit found a partition this member no longer owns; nothing
    /// was written (D13, etcd-keys.md §7).
    NotOwner,
    /// Partition claims still conflicted after the last rebalance round, and
    /// the member has left its group (D13, etcd-keys.md §6).
    RebalanceFailed,
    /// A topic, group or consumer id breaks its naming rule (D9).
    InvalidName,
}

impl ClientError {
    /// An [`ClientError::Etcd`] error from any error or message, e.g. an
    /// `etcd_client::Error` or a create-only transaction that lost.
    pub fn etcd(cause: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self::Etcd(Arc::from(cause.into()))
    }

    /// Whether trying again (after a metadata refresh, or a new etcd
    /// request) may succeed: I/O errors, timeouts, closed connections, broker
    /// errors 3 and 6, and etcd failures.
    pub fn is_retriable(&self) -> bool {
        match self {
            Self::Io(_) | Self::Timeout | Self::ConnectionClosed | Self::Etcd(_) => true,
            Self::Broker(code) => code.needs_metadata_refresh(),
            _ => false,
        }
    }
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Timeout => write!(f, "request timed out"),
            Self::ConnectionClosed => write!(f, "broker closed the connection"),
            Self::Broker(code) => write!(f, "broker error {} ({code:?})", code.code()),
            Self::Encode(e) => write!(f, "encode error: {e}"),
            Self::Decode(e) => write!(f, "decode error: {e}"),
            Self::CorrelationMismatch { expected, got } => {
                write!(f, "response correlation id {got}, expected {expected}")
            }
            Self::UnexpectedResponse => write!(f, "response is for a different API"),
            Self::NoBrokerAvailable => write!(f, "no broker answered"),
            Self::UnknownTopic(topic) => write!(f, "unknown topic {topic:?}"),
            Self::UnknownPartition { topic, partition } => {
                write!(f, "topic {topic:?} has no partition {partition}")
            }
            Self::RecordTooLarge { size, max } => {
                write!(
                    f,
                    "record of {size} bytes exceeds the {max}-byte message limit"
                )
            }
            Self::Closed => write!(f, "producer is closed"),
            Self::Etcd(e) => write!(f, "etcd: {e}"),
            Self::NotOwner => {
                write!(
                    f,
                    "commit rejected: a partition is no longer owned by this member"
                )
            }
            Self::RebalanceFailed => {
                write!(f, "rebalance failed: partition claims kept conflicting")
            }
            Self::InvalidName => write!(f, "invalid topic, group or consumer id"),
        }
    }
}

impl Error for ClientError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(e) => Some(e.as_ref()),
            Self::Encode(e) => Some(e),
            Self::Decode(e) => Some(e),
            Self::Etcd(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

impl From<io::Error> for ClientError {
    fn from(e: io::Error) -> Self {
        Self::Io(Arc::new(e))
    }
}

impl From<EncodeError> for ClientError {
    fn from(e: EncodeError) -> Self {
        Self::Encode(e)
    }
}

impl From<DecodeError> for ClientError {
    fn from(e: DecodeError) -> Self {
        Self::Decode(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retriable_follows_the_contract_table() {
        let retriable = [
            ClientError::from(io::Error::other("x")),
            ClientError::Timeout,
            ClientError::ConnectionClosed,
            ClientError::Broker(ErrorCode::UnknownTopicOrPartition),
            ClientError::Broker(ErrorCode::NotLeaderForPartition),
            ClientError::etcd("lease lost"),
        ];
        let fatal = [
            ClientError::Broker(ErrorCode::CorruptMessage),
            ClientError::Broker(ErrorCode::MessageTooLarge),
            ClientError::Broker(ErrorCode::Unknown),
            ClientError::UnknownTopic("t".into()),
            ClientError::NoBrokerAvailable,
            ClientError::Closed,
            ClientError::RecordTooLarge { size: 2, max: 1 },
            ClientError::NotOwner,
            ClientError::RebalanceFailed,
            ClientError::InvalidName,
        ];
        assert!(retriable.iter().all(ClientError::is_retriable));
        assert!(!fatal.iter().any(ClientError::is_retriable));
    }

    #[test]
    fn display_and_source() {
        let e = ClientError::Broker(ErrorCode::NotLeaderForPartition);
        assert!(e.to_string().contains('6'));
        let io = ClientError::from(io::Error::other("boom"));
        assert!(io.source().is_some());
        assert!(ClientError::Timeout.source().is_none());
        assert!(
            ClientError::NotOwner
                .to_string()
                .contains("no longer owned")
        );
    }

    #[test]
    fn clones_share_the_io_error() {
        let e = ClientError::from(io::Error::other("boom"));
        let copy = e.clone();
        assert_eq!(e.to_string(), copy.to_string());
    }

    #[test]
    fn etcd_keeps_its_cause_from_an_error_or_a_message() {
        let from_msg = ClientError::etcd("txn lost").clone();
        assert_eq!(from_msg.to_string(), "etcd: txn lost");
        assert_eq!(
            from_msg.source().map(ToString::to_string),
            Some("txn lost".to_owned())
        );
        let from_err = ClientError::etcd(io::Error::other("refused"));
        assert!(from_err.to_string().ends_with("refused"));
    }
}
