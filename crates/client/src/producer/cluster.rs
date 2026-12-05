//! Cached cluster metadata and connections by broker id (client contract
//! section 3).
//!
//! Private to the producer until the shared `metadata.rs` is decided.
//! Everything comes from the Metadata API; the client never reads etcd.

use std::collections::HashMap;
use std::time::Duration;

use mk_protocol::{
    BrokerMetadata, ErrorCode, MetadataRequest, MetadataResponse, PartitionMetadata, Request,
    Response,
};
use tokio::time::timeout;

use super::conn::Connection;
use super::error::ProducerError;

/// What the producer knows about brokers and topics.
#[derive(Debug)]
pub(crate) struct Cluster {
    bootstrap: Vec<String>,
    client_id: String,
    request_timeout: Duration,
    brokers: HashMap<i32, BrokerMetadata>,
    /// Partitions of each known topic, sorted by id.
    topics: HashMap<String, Vec<PartitionMetadata>>,
    connections: HashMap<i32, Connection>,
}

/// `host:port` of a broker.
fn address(broker: &BrokerMetadata) -> String {
    format!("{}:{}", broker.host, broker.port)
}

impl Cluster {
    pub(crate) fn new(
        bootstrap: Vec<String>,
        client_id: String,
        request_timeout: Duration,
    ) -> Self {
        Self {
            bootstrap,
            client_id,
            request_timeout,
            brokers: HashMap::new(),
            topics: HashMap::new(),
            connections: HashMap::new(),
        }
    }

    /// Fetches metadata for `topics` (all topics if empty) from the first
    /// known broker, then bootstrap address, that answers.
    pub(crate) async fn refresh(&mut self, topics: &[String]) -> Result<(), ProducerError> {
        let mut candidates: Vec<String> = self.brokers.values().map(address).collect();
        for addr in &self.bootstrap {
            if !candidates.contains(addr) {
                candidates.push(addr.clone());
            }
        }
        let request = Request::Metadata(MetadataRequest {
            topics: topics.to_vec(),
        });
        for addr in candidates {
            let attempt = async {
                let mut conn = Connection::connect(&addr, &self.client_id).await?;
                conn.call(&request).await
            };
            if let Ok(Ok(Response::Metadata(metadata))) =
                timeout(self.request_timeout, attempt).await
            {
                self.apply(topics, metadata);
                return Ok(());
            }
        }
        Err(ProducerError::NoBrokerAvailable)
    }

    /// Replaces the broker list and the requested topics with `metadata`.
    /// A requested topic missing from the answer no longer exists (protocol
    /// open question 9), so it leaves the cache.
    fn apply(&mut self, requested: &[String], metadata: MetadataResponse) {
        self.brokers = metadata
            .brokers
            .into_iter()
            .map(|broker| (broker.id, broker))
            .collect();
        self.connections
            .retain(|id, _| self.brokers.contains_key(id));
        if requested.is_empty() {
            self.topics.clear();
        } else {
            for topic in requested {
                self.topics.remove(topic);
            }
        }
        for mut topic in metadata.topics {
            topic.partitions.sort_by_key(|p| p.id);
            self.topics.insert(topic.name, topic.partitions);
        }
    }

    /// Partitions of `topic`, sorted by id, if the topic is known.
    pub(crate) fn partitions(&self, topic: &str) -> Option<&[PartitionMetadata]> {
        self.topics.get(topic).map(Vec::as_slice)
    }

    /// Broker id leading `topic`/`partition`.
    ///
    /// A partition without a leader, or whose leader is not in the broker
    /// list, reads as error 6: retriable after a metadata refresh.
    pub(crate) fn leader(&self, topic: &str, partition: i32) -> Result<i32, ProducerError> {
        let partitions = self
            .partitions(topic)
            .ok_or_else(|| ProducerError::UnknownTopic(topic.to_owned()))?;
        let found = partitions
            .iter()
            .find(|p| p.id == partition)
            .ok_or_else(|| ProducerError::UnknownPartition {
                topic: topic.to_owned(),
                partition,
            })?;
        found
            .leader()
            .filter(|id| self.brokers.contains_key(id))
            .ok_or(ProducerError::Broker(ErrorCode::NotLeaderForPartition))
    }

    /// The open connection to broker `id`, connecting first if needed.
    pub(crate) async fn connection(&mut self, id: i32) -> Result<&mut Connection, ProducerError> {
        if !self.connections.contains_key(&id) {
            let broker = self
                .brokers
                .get(&id)
                .ok_or(ProducerError::Broker(ErrorCode::NotLeaderForPartition))?;
            let conn = timeout(
                self.request_timeout,
                Connection::connect(&address(broker), &self.client_id),
            )
            .await
            .map_err(|_| ProducerError::Timeout)??;
            self.connections.insert(id, conn);
        }
        self.connections
            .get_mut(&id)
            .ok_or(ProducerError::ConnectionClosed)
    }

    /// Drops the connection to broker `id`, e.g. after a failed call.
    pub(crate) fn disconnect(&mut self, id: i32) {
        self.connections.remove(&id);
    }
}

#[cfg(test)]
mod tests {
    use mk_protocol::TopicMetadata;

    use super::*;

    fn cluster() -> Cluster {
        Cluster::new(vec![], "test".to_owned(), Duration::from_secs(1))
    }

    fn metadata(topics: &[(&str, &[(i32, i32)])]) -> MetadataResponse {
        MetadataResponse {
            brokers: vec![BrokerMetadata {
                id: 1,
                host: "127.0.0.1".to_owned(),
                port: 9092,
            }],
            topics: topics
                .iter()
                .map(|(name, parts)| TopicMetadata {
                    name: (*name).to_owned(),
                    partitions: parts
                        .iter()
                        .map(|&(id, leader)| PartitionMetadata { id, leader })
                        .collect(),
                })
                .collect(),
        }
    }

    #[test]
    fn apply_sorts_partitions_and_finds_leaders() {
        let mut c = cluster();
        c.apply(&[], metadata(&[("chat", &[(1, 1), (0, 1), (2, -1)])]));
        let ids: Vec<i32> = c.partitions("chat").unwrap().iter().map(|p| p.id).collect();
        assert_eq!(ids, [0, 1, 2]);
        assert_eq!(c.leader("chat", 0).unwrap(), 1);
        assert!(matches!(
            c.leader("chat", 2),
            Err(ProducerError::Broker(ErrorCode::NotLeaderForPartition))
        ));
        assert!(matches!(
            c.leader("chat", 9),
            Err(ProducerError::UnknownPartition { partition: 9, .. })
        ));
        assert!(matches!(
            c.leader("nope", 0),
            Err(ProducerError::UnknownTopic(_))
        ));
    }

    #[test]
    fn leader_missing_from_broker_list_is_retriable() {
        let mut c = cluster();
        c.apply(&[], metadata(&[("chat", &[(0, 7)])]));
        let err = c.leader("chat", 0).unwrap_err();
        assert!(err.is_retriable());
    }

    #[test]
    fn apply_for_named_topics_keeps_others_and_drops_missing() {
        let mut c = cluster();
        c.apply(&[], metadata(&[("chat", &[(0, 1)]), ("stats", &[(0, 1)])]));
        // Asked for "chat" and "stats"; the answer lacks "stats", so it goes.
        c.apply(
            &["chat".to_owned(), "stats".to_owned()],
            metadata(&[("chat", &[(0, 1), (1, 1)])]),
        );
        assert_eq!(c.partitions("chat").unwrap().len(), 2);
        assert!(c.partitions("stats").is_none());
        // Asking for one topic leaves the others cached.
        c.apply(&[], metadata(&[("chat", &[(0, 1)]), ("stats", &[(0, 1)])]));
        c.apply(&["stats".to_owned()], metadata(&[("stats", &[(0, 1)])]));
        assert!(c.partitions("chat").is_some());
        c.apply(&[], metadata(&[]));
        assert!(c.partitions("chat").is_none());
    }

    #[tokio::test]
    async fn refresh_without_any_broker_fails() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        drop(listener);
        let mut c = Cluster::new(vec![addr], "t".to_owned(), Duration::from_secs(1));
        assert!(matches!(
            c.refresh(&[]).await,
            Err(ProducerError::NoBrokerAvailable)
        ));
    }

    #[tokio::test]
    async fn connection_to_unknown_broker_is_retriable() {
        let mut c = cluster();
        let err = c.connection(3).await.unwrap_err();
        assert!(err.is_retriable());
        c.disconnect(3); // no-op on a missing connection
    }
}
