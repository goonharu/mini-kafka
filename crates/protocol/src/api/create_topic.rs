//! CreateTopic, api_key 19 (contract section 11).
//!
//! ```text
//! request:  topic:string  partitions:i32
//! response: error:i16
//! ```
//!
//! Any broker can answer. It runs [`CreateTopicRequest::validate`] first, so a
//! bad request never reaches etcd, then writes every partition in one etcd
//! transaction that fails if the topic already exists (`etcd-keys.md` §4).

use bytes::{Buf, BufMut};

use crate::error::{DecodeError, EncodeError};
use crate::error_code::ErrorCode;
use crate::primitive::{get_i32, get_string, put_string};

/// Create a topic with a fixed number of partitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTopicRequest {
    /// Topic name; [`CreateTopicRequest::validate`] gives the rules.
    pub topic: String,
    /// Number of partitions, 1 to [`CreateTopicRequest::MAX_PARTITIONS`].
    pub partitions: i32,
}

impl CreateTopicRequest {
    /// Longest topic name. It keeps the storage directory
    /// `<topic>-<partition>` under ext4's 255-byte name limit (`etcd-keys.md` §2).
    pub const MAX_NAME_LEN: usize = 200;

    /// Most partitions one topic can have: etcd's default `--max-txn-ops`,
    /// because creation writes one key per partition in one transaction.
    pub const MAX_PARTITIONS: i32 = 128;

    /// Writes the body. Fails only if `topic` is longer than `u16::MAX` bytes.
    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), EncodeError> {
        put_string(buf, &self.topic)?;
        buf.put_i32(self.partitions);
        Ok(())
    }

    /// Reads the body.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self {
            topic: get_string(buf)?,
            partitions: get_i32(buf)?,
        })
    }

    /// The checks a broker runs before it touches etcd, in contract order:
    /// the name first, then the partition count. A client may run them too,
    /// to fail before sending.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::InvalidTopicException`] if `topic` is empty, longer than
    /// [`Self::MAX_NAME_LEN`], `.` or `..`, or has a character outside
    /// `[a-z0-9._-]`; otherwise [`ErrorCode::InvalidPartitions`] if
    /// `partitions` is below 1 or above [`Self::MAX_PARTITIONS`].
    ///
    /// Names are lowercase only, so `Chat` and `chat` can never be two topics
    /// whose directories collide on a case-insensitive disk (D9).
    pub fn validate(&self) -> Result<(), ErrorCode> {
        let name_ok = !self.topic.is_empty()
            && self.topic.len() <= Self::MAX_NAME_LEN
            && !matches!(self.topic.as_str(), "." | "..")
            && self.topic.bytes().all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
            });
        if !name_ok {
            return Err(ErrorCode::InvalidTopicException);
        }
        if !(1..=Self::MAX_PARTITIONS).contains(&self.partitions) {
            return Err(ErrorCode::InvalidPartitions);
        }
        Ok(())
    }
}

/// The outcome of a CreateTopic request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreateTopicResponse {
    /// [`ErrorCode::None`] once the topic's keys are committed in etcd.
    pub error: ErrorCode,
}

impl CreateTopicResponse {
    /// Writes the body.
    pub fn encode(&self, buf: &mut impl BufMut) {
        self.error.encode(buf);
    }

    /// Reads the body.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self {
            error: ErrorCode::decode(buf)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn request(topic: &str, partitions: i32) -> CreateTopicRequest {
        CreateTopicRequest {
            topic: topic.to_owned(),
            partitions,
        }
    }

    #[test]
    fn limits_match_the_contract() {
        assert_eq!(CreateTopicRequest::MAX_NAME_LEN, 200);
        assert_eq!(CreateTopicRequest::MAX_PARTITIONS, 128);
    }

    #[test]
    fn request_layout_and_round_trip() {
        let req = request("chat", 3);
        let mut buf = Vec::new();
        req.encode(&mut buf).unwrap();
        assert_eq!(buf, [0, 4, b'c', b'h', b'a', b't', 0, 0, 0, 3]);
        let mut r = Bytes::from(buf);
        assert_eq!(CreateTopicRequest::decode(&mut r), Ok(req));
        assert!(r.is_empty());
        assert!(CreateTopicRequest::decode(&mut Bytes::from_static(&[0, 1, b'x', 0])).is_err());
    }

    #[test]
    fn request_with_huge_topic_fails_to_encode() {
        assert_eq!(
            request(&"x".repeat(70_000), 1).encode(&mut Vec::new()),
            Err(EncodeError::StringTooLong { len: 70_000 })
        );
    }

    #[test]
    fn response_layout_and_round_trip() {
        for error in [
            ErrorCode::None,
            ErrorCode::InvalidTopicException,
            ErrorCode::TopicAlreadyExists,
            ErrorCode::InvalidPartitions,
            ErrorCode::Unknown,
        ] {
            let resp = CreateTopicResponse { error };
            let mut buf = Vec::new();
            resp.encode(&mut buf);
            assert_eq!(buf, error.code().to_be_bytes());
            assert_eq!(CreateTopicResponse::decode(&mut Bytes::from(buf)), Ok(resp));
        }
        assert!(CreateTopicResponse::decode(&mut Bytes::from_static(&[0])).is_err());
    }

    #[test]
    fn valid_requests_pass() {
        let longest = "a".repeat(CreateTopicRequest::MAX_NAME_LEN);
        // Dots are fine anywhere; only the names "." and ".." are refused.
        for topic in [
            "chat",
            "x",
            "chat-room_2.log",
            "2026",
            ".chat",
            "...",
            longest.as_str(),
        ] {
            assert_eq!(request(topic, 1).validate(), Ok(()), "{topic:?}");
        }
        let most = request("chat", CreateTopicRequest::MAX_PARTITIONS);
        assert_eq!(most.validate(), Ok(()));
    }

    #[test]
    fn bad_names_are_invalid_topic() {
        let too_long = "a".repeat(CreateTopicRequest::MAX_NAME_LEN + 1);
        for topic in [
            "",
            too_long.as_str(),
            ".",
            "..",
            "Chat",
            "CHAT",
            "chat-Room_2.log",
            "chat room",
            "chat/0",
            "café",
            "a*",
        ] {
            assert_eq!(
                request(topic, 1).validate(),
                Err(ErrorCode::InvalidTopicException),
                "{topic:?}"
            );
        }
    }

    #[test]
    fn bad_partition_counts_are_invalid_partitions() {
        let too_many = CreateTopicRequest::MAX_PARTITIONS + 1;
        for partitions in [i32::MIN, -1, 0, too_many, i32::MAX] {
            assert_eq!(
                request("chat", partitions).validate(),
                Err(ErrorCode::InvalidPartitions),
                "{partitions}"
            );
        }
    }

    #[test]
    fn name_is_checked_before_partitions() {
        assert_eq!(
            request("", 0).validate(),
            Err(ErrorCode::InvalidTopicException)
        );
    }
}
