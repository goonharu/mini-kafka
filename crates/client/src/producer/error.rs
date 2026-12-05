//! Producer errors (client contract section 4).

use std::fmt;
use std::io;
use std::sync::Arc;

use mk_protocol::{DecodeError, EncodeError, ErrorCode};

/// Why a producer call, or the delivery of a record, failed.
///
/// `Clone`, so one failed request can fail every record of its batch. Meant
/// to become the shared `ClientError` once `error.rs` is decided.
#[derive(Debug, Clone)]
pub enum ProducerError {
    /// Connecting, reading or writing failed.
    Io(Arc<io::Error>),
    /// No response within `request_timeout`.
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
    /// The record names a partition the topic does not have.
    UnknownPartition {
        /// Topic of the record.
        topic: String,
        /// Partition the record asked for.
        partition: i32,
    },
    /// One record is bigger than `max_request_bytes`.
    RecordTooLarge {
        /// Encoded size of the record.
        size: usize,
        /// The limit it exceeds.
        max: usize,
    },
    /// The producer's background task has stopped.
    Closed,
}

impl ProducerError {
    /// Whether resending after a metadata refresh may succeed: I/O errors,
    /// timeouts, closed connections, and broker errors 3 and 6.
    pub fn is_retriable(&self) -> bool {
        match self {
            Self::Io(_) | Self::Timeout | Self::ConnectionClosed => true,
            Self::Broker(code) => code.needs_metadata_refresh(),
            _ => false,
        }
    }
}

impl fmt::Display for ProducerError {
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
                    "record of {size} bytes exceeds the {max}-byte request limit"
                )
            }
            Self::Closed => write!(f, "producer is closed"),
        }
    }
}

impl std::error::Error for ProducerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e.as_ref()),
            Self::Encode(e) => Some(e),
            Self::Decode(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for ProducerError {
    fn from(e: io::Error) -> Self {
        Self::Io(Arc::new(e))
    }
}

impl From<EncodeError> for ProducerError {
    fn from(e: EncodeError) -> Self {
        Self::Encode(e)
    }
}

impl From<DecodeError> for ProducerError {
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
            ProducerError::from(io::Error::other("x")),
            ProducerError::Timeout,
            ProducerError::ConnectionClosed,
            ProducerError::Broker(ErrorCode::UnknownTopicOrPartition),
            ProducerError::Broker(ErrorCode::NotLeaderForPartition),
        ];
        let fatal = [
            ProducerError::Broker(ErrorCode::CorruptMessage),
            ProducerError::Broker(ErrorCode::MessageTooLarge),
            ProducerError::Broker(ErrorCode::Unknown),
            ProducerError::UnknownTopic("t".into()),
            ProducerError::NoBrokerAvailable,
            ProducerError::Closed,
            ProducerError::RecordTooLarge { size: 2, max: 1 },
        ];
        assert!(retriable.iter().all(ProducerError::is_retriable));
        assert!(!fatal.iter().any(ProducerError::is_retriable));
    }

    #[test]
    fn display_and_source() {
        let e = ProducerError::Broker(ErrorCode::NotLeaderForPartition);
        assert!(e.to_string().contains('6'));
        let io = ProducerError::from(io::Error::other("boom"));
        assert!(std::error::Error::source(&io).is_some());
        assert!(std::error::Error::source(&ProducerError::Timeout).is_none());
    }

    #[test]
    fn clones_share_the_io_error() {
        let e = ProducerError::from(io::Error::other("boom"));
        let copy = e.clone();
        assert_eq!(e.to_string(), copy.to_string());
    }
}
