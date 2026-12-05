//! Errors that end an `mk` command.

use std::fmt;
use std::io;

use mk_client::ProducerError;
use mk_protocol::{DecodeError, EncodeError, ErrorCode};

/// Why an `mk` command failed.
#[derive(Debug)]
pub enum CliError {
    /// Reading input, writing output or a socket failed.
    Io(io::Error),
    /// A request could not be encoded.
    Encode(EncodeError),
    /// A response could not be decoded.
    Decode(DecodeError),
    /// The producer failed.
    Producer(ProducerError),
    /// A broker answered with an error code.
    Broker {
        /// The code.
        code: ErrorCode,
        /// What was being asked, for the message.
        context: String,
    },
    /// No bootstrap broker answered.
    NoBrokerAvailable,
    /// The topic does not exist.
    UnknownTopic(String),
    /// The topic has no such partition.
    UnknownPartition {
        /// Topic asked for.
        topic: String,
        /// Partition asked for.
        partition: i32,
    },
    /// The partition currently has no leader.
    NoLeader {
        /// Topic of the partition.
        topic: String,
        /// The partition.
        partition: i32,
    },
    /// No response within `--timeout-ms`.
    Timeout,
    /// The broker closed the connection before answering.
    ConnectionClosed,
    /// The response did not match the request (wrong id or wrong API).
    UnexpectedResponse,
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "{e}"),
            Self::Encode(e) => write!(f, "cannot encode request: {e}"),
            Self::Decode(e) => write!(f, "cannot decode response: {e}"),
            Self::Producer(e) => write!(f, "{e}"),
            Self::Broker { code, context } => {
                write!(f, "{context}: broker error {} ({code:?})", code.code())
            }
            Self::NoBrokerAvailable => write!(f, "no bootstrap broker answered"),
            Self::UnknownTopic(topic) => write!(f, "topic {topic:?} does not exist"),
            Self::UnknownPartition { topic, partition } => {
                write!(f, "topic {topic:?} has no partition {partition}")
            }
            Self::NoLeader { topic, partition } => {
                write!(f, "partition {partition} of {topic:?} has no leader")
            }
            Self::Timeout => write!(f, "timed out waiting for the broker"),
            Self::ConnectionClosed => write!(f, "broker closed the connection"),
            Self::UnexpectedResponse => write!(f, "broker sent an unexpected response"),
        }
    }
}

impl std::error::Error for CliError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Encode(e) => Some(e),
            Self::Decode(e) => Some(e),
            Self::Producer(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for CliError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<EncodeError> for CliError {
    fn from(e: EncodeError) -> Self {
        Self::Encode(e)
    }
}

impl From<DecodeError> for CliError {
    fn from(e: DecodeError) -> Self {
        Self::Decode(e)
    }
}

impl From<ProducerError> for CliError {
    fn from(e: ProducerError) -> Self {
        Self::Producer(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_name_the_problem() {
        let e = CliError::Broker {
            code: ErrorCode::NotLeaderForPartition,
            context: "ListOffsets chat/0".to_owned(),
        };
        assert_eq!(
            e.to_string(),
            "ListOffsets chat/0: broker error 6 (NotLeaderForPartition)"
        );
        assert!(
            CliError::UnknownTopic("x".into())
                .to_string()
                .contains("\"x\"")
        );
    }

    #[test]
    fn conversions_keep_the_source() {
        let e = CliError::from(io::Error::other("disk"));
        assert!(std::error::Error::source(&e).is_some());
        let e = CliError::from(ProducerError::Closed);
        assert!(matches!(e, CliError::Producer(ProducerError::Closed)));
        assert!(std::error::Error::source(&CliError::Timeout).is_none());
    }
}
