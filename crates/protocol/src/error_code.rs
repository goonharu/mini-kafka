//! Error codes carried in response bodies (contract section 9).
//!
//! Same numbers and names as Kafka, so Kafka's documentation works as a
//! reference. Protocol errors (oversized frame, malformed header, unknown
//! `api_key` or `api_version`) have no code: the broker closes the connection.

use bytes::{Buf, BufMut};

use crate::error::DecodeError;
use crate::primitive::get_i16;

/// The outcome of a request, as the `error:i16` field of its response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    /// 0: success.
    None,
    /// -1: unexpected broker error (such as etcd failing during CreateTopic),
    /// or an unsupported ListOffsets `time`.
    Unknown,
    /// 1: Fetch `offset` is below the earliest or above the high watermark.
    OffsetOutOfRange,
    /// 2: Produce message set has a bad CRC, `size`, `magic` or `attributes`.
    CorruptMessage,
    /// 3: the topic or partition does not exist.
    UnknownTopicOrPartition,
    /// 6: this broker does not lead the partition; refresh metadata.
    NotLeaderForPartition,
    /// 10: a produced message is above the broker's max message size.
    MessageTooLarge,
    /// 17: CreateTopic `topic` is empty, too long, `.` or `..`, or has a
    /// character outside `[a-z0-9._-]` (lowercase only, D9).
    InvalidTopicException,
    /// 36: CreateTopic found a topic with that name already.
    TopicAlreadyExists,
    /// 37: CreateTopic `partitions` is below 1 or above the maximum.
    InvalidPartitions,
}

impl ErrorCode {
    /// The wire value.
    pub fn code(self) -> i16 {
        match self {
            Self::None => 0,
            Self::Unknown => -1,
            Self::OffsetOutOfRange => 1,
            Self::CorruptMessage => 2,
            Self::UnknownTopicOrPartition => 3,
            Self::NotLeaderForPartition => 6,
            Self::MessageTooLarge => 10,
            Self::InvalidTopicException => 17,
            Self::TopicAlreadyExists => 36,
            Self::InvalidPartitions => 37,
        }
    }

    /// Maps a wire value to a code. Values this version does not define map
    /// to [`ErrorCode::Unknown`], so a newer broker's codes still read as
    /// errors instead of breaking the connection (Kafka clients do the same).
    pub fn from_code(code: i16) -> Self {
        match code {
            0 => Self::None,
            1 => Self::OffsetOutOfRange,
            2 => Self::CorruptMessage,
            3 => Self::UnknownTopicOrPartition,
            6 => Self::NotLeaderForPartition,
            10 => Self::MessageTooLarge,
            17 => Self::InvalidTopicException,
            36 => Self::TopicAlreadyExists,
            37 => Self::InvalidPartitions,
            _ => Self::Unknown,
        }
    }

    /// Whether this code means success.
    pub fn is_ok(self) -> bool {
        self == Self::None
    }

    /// Whether the client should refresh metadata and retry (contract
    /// section 7: on error 3 or 6).
    pub fn needs_metadata_refresh(self) -> bool {
        matches!(
            self,
            Self::UnknownTopicOrPartition | Self::NotLeaderForPartition
        )
    }

    /// Writes the code as an `i16`.
    pub fn encode(self, buf: &mut impl BufMut) {
        buf.put_i16(self.code());
    }

    /// Reads an `i16` code.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self::from_code(get_i16(buf)?))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    const ALL: [ErrorCode; 10] = [
        ErrorCode::None,
        ErrorCode::Unknown,
        ErrorCode::OffsetOutOfRange,
        ErrorCode::CorruptMessage,
        ErrorCode::UnknownTopicOrPartition,
        ErrorCode::NotLeaderForPartition,
        ErrorCode::MessageTooLarge,
        ErrorCode::InvalidTopicException,
        ErrorCode::TopicAlreadyExists,
        ErrorCode::InvalidPartitions,
    ];

    #[test]
    fn codes_match_kafka() {
        let codes: Vec<i16> = ALL.iter().map(|c| c.code()).collect();
        assert_eq!(codes, [0, -1, 1, 2, 3, 6, 10, 17, 36, 37]);
    }

    #[test]
    fn from_code_round_trips_and_maps_unknown() {
        for c in ALL {
            assert_eq!(ErrorCode::from_code(c.code()), c);
        }
        assert_eq!(ErrorCode::from_code(35), ErrorCode::Unknown);
        assert_eq!(ErrorCode::from_code(-7), ErrorCode::Unknown);
    }

    #[test]
    fn only_none_is_ok() {
        assert!(ErrorCode::None.is_ok());
        assert!(ALL[1..].iter().all(|c| !c.is_ok()));
    }

    #[test]
    fn refresh_on_3_and_6_only() {
        let refresh: Vec<i16> = ALL
            .iter()
            .filter(|c| c.needs_metadata_refresh())
            .map(|c| c.code())
            .collect();
        assert_eq!(refresh, [3, 6]);
    }

    #[test]
    fn encode_decode_round_trip() {
        let mut buf = Vec::new();
        ErrorCode::NotLeaderForPartition.encode(&mut buf);
        assert_eq!(buf, [0, 6]);
        assert_eq!(
            ErrorCode::decode(&mut Bytes::from(buf)),
            Ok(ErrorCode::NotLeaderForPartition)
        );
        assert!(ErrorCode::decode(&mut Bytes::from_static(&[0])).is_err());
    }
}
