//! Metadata, api_key 3 (contract section 7).
//!
//! ```text
//! request:  topics:array<string>                       empty = all topics
//! response: brokers:array<{ id:i32  host:string  port:u16 }>
//!           topics:array<{ name:string  partitions:array<{ id:i32  leader:i32 }> }>
//! ```
//!
//! Any broker can answer; it reads brokers and partition leaders from etcd.
//! Clients bootstrap from any broker, then connect to each partition's
//! leader, and refresh metadata on error 3 or 6. A requested topic that does
//! not exist is left out of the response (open question 9 in the contract).

use bytes::{Buf, BufMut};

use crate::error::{DecodeError, EncodeError};
use crate::primitive::{get_array, get_i32, get_string, get_u16, put_array, put_string};

/// Ask which brokers exist and who leads each partition.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MetadataRequest {
    /// Topics to describe; empty means all topics.
    pub topics: Vec<String>,
}

impl MetadataRequest {
    /// Writes the body. Fails if a topic name is longer than `u16::MAX`
    /// bytes; callers discard the buffer on error.
    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), EncodeError> {
        put_array(buf, &self.topics, |b, t| put_string(b, t))
    }

    /// Reads the body.
    pub fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self {
            topics: get_array(buf, get_string)?,
        })
    }
}

/// One live broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerMetadata {
    /// Broker id, as used in [`PartitionMetadata::leader`].
    pub id: i32,
    /// Host name or IP address clients connect to.
    pub host: String,
    /// TCP port clients connect to.
    pub port: u16,
}

impl BrokerMetadata {
    fn encode(&self, buf: &mut impl BufMut) -> Result<(), EncodeError> {
        buf.put_i32(self.id);
        put_string(buf, &self.host)?;
        buf.put_u16(self.port);
        Ok(())
    }

    fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self {
            id: get_i32(buf)?,
            host: get_string(buf)?,
            port: get_u16(buf)?,
        })
    }
}

/// One partition of a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionMetadata {
    /// Partition id within the topic.
    pub id: i32,
    /// Id of the broker leading this partition, or
    /// [`PartitionMetadata::NO_LEADER`].
    pub leader: i32,
}

impl PartitionMetadata {
    /// `leader` value for a partition that currently has no leader.
    pub const NO_LEADER: i32 = -1;

    /// The leader's broker id, or `None` if there is no leader.
    pub fn leader(&self) -> Option<i32> {
        (self.leader != Self::NO_LEADER).then_some(self.leader)
    }

    fn encode(&self, buf: &mut impl BufMut) {
        buf.put_i32(self.id);
        buf.put_i32(self.leader);
    }

    fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self {
            id: get_i32(buf)?,
            leader: get_i32(buf)?,
        })
    }
}

/// One topic and its partitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicMetadata {
    /// Topic name.
    pub name: String,
    /// Every partition of the topic.
    pub partitions: Vec<PartitionMetadata>,
}

impl TopicMetadata {
    fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        put_string(buf, &self.name)?;
        put_array(buf, &self.partitions, |b, p| {
            p.encode(b);
            Ok(())
        })
    }

    fn decode<B: Buf>(buf: &mut B) -> Result<Self, DecodeError> {
        Ok(Self {
            name: get_string(buf)?,
            partitions: get_array(buf, PartitionMetadata::decode)?,
        })
    }
}

/// Brokers and topic layout.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MetadataResponse {
    /// Every live broker.
    pub brokers: Vec<BrokerMetadata>,
    /// The requested topics that exist (all topics if none were named).
    pub topics: Vec<TopicMetadata>,
}

impl MetadataResponse {
    /// Writes the body. Fails if a host or topic name is longer than
    /// `u16::MAX` bytes; callers discard the buffer on error.
    pub fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        put_array(buf, &self.brokers, |b, broker| broker.encode(b))?;
        put_array(buf, &self.topics, |b, topic| topic.encode(b))
    }

    /// Reads the body.
    pub fn decode<B: Buf>(buf: &mut B) -> Result<Self, DecodeError> {
        Ok(Self {
            brokers: get_array(buf, BrokerMetadata::decode)?,
            topics: get_array(buf, TopicMetadata::decode)?,
        })
    }

    /// The broker leading `topic`/`partition`, if the topic, the partition
    /// and a leader all exist.
    pub fn leader_of(&self, topic: &str, partition: i32) -> Option<&BrokerMetadata> {
        let leader = self
            .topics
            .iter()
            .find(|t| t.name == topic)?
            .partitions
            .iter()
            .find(|p| p.id == partition)?
            .leader()?;
        self.brokers.iter().find(|b| b.id == leader)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn response() -> MetadataResponse {
        MetadataResponse {
            brokers: vec![
                BrokerMetadata {
                    id: 1,
                    host: "broker-1".to_owned(),
                    port: 9092,
                },
                BrokerMetadata {
                    id: 2,
                    host: "10.0.0.2".to_owned(),
                    port: 9093,
                },
            ],
            topics: vec![TopicMetadata {
                name: "chat".to_owned(),
                partitions: vec![
                    PartitionMetadata { id: 0, leader: 2 },
                    PartitionMetadata {
                        id: 1,
                        leader: PartitionMetadata::NO_LEADER,
                    },
                ],
            }],
        }
    }

    #[test]
    fn request_round_trip_including_all_topics() {
        for req in [
            MetadataRequest::default(),
            MetadataRequest {
                topics: vec!["chat".to_owned(), "stats".to_owned()],
            },
        ] {
            let mut buf = Vec::new();
            req.encode(&mut buf).unwrap();
            assert_eq!(MetadataRequest::decode(&mut Bytes::from(buf)), Ok(req));
        }
        let mut empty = Vec::new();
        MetadataRequest::default().encode(&mut empty).unwrap();
        assert_eq!(empty, [0, 0, 0, 0]);
    }

    #[test]
    fn response_round_trip() {
        let mut buf = Vec::new();
        response().encode(&mut buf).unwrap();
        let mut r = Bytes::from(buf);
        assert_eq!(MetadataResponse::decode(&mut r), Ok(response()));
        assert!(r.is_empty());
    }

    #[test]
    fn response_layout_of_one_broker() {
        let resp = MetadataResponse {
            brokers: vec![BrokerMetadata {
                id: 7,
                host: "h".to_owned(),
                port: 80,
            }],
            topics: vec![],
        };
        let mut buf = Vec::new();
        resp.encode(&mut buf).unwrap();
        assert_eq!(buf, [0, 0, 0, 1, 0, 0, 0, 7, 0, 1, b'h', 0, 80, 0, 0, 0, 0]);
    }

    #[test]
    fn response_truncated_fails() {
        let mut buf = Vec::new();
        response().encode(&mut buf).unwrap();
        buf.truncate(buf.len() - 3);
        assert!(MetadataResponse::decode(&mut Bytes::from(buf)).is_err());
    }

    #[test]
    fn leader_lookup() {
        let resp = response();
        assert_eq!(resp.leader_of("chat", 0).map(|b| b.port), Some(9093));
        assert_eq!(resp.leader_of("chat", 1), None); // no leader
        assert_eq!(resp.leader_of("chat", 5), None); // no such partition
        assert_eq!(resp.leader_of("nope", 0), None); // no such topic
    }

    #[test]
    fn partition_leader_option() {
        assert_eq!(PartitionMetadata { id: 0, leader: 3 }.leader(), Some(3));
        assert_eq!(
            PartitionMetadata {
                id: 0,
                leader: PartitionMetadata::NO_LEADER
            }
            .leader(),
            None
        );
    }
}
