//! Cluster administration: `mk create`, `mk topics` and `mk offsets`.

use std::time::Duration;

use mk_protocol::{
    CreateTopicRequest, ErrorCode, ListOffsetsRequest, MetadataRequest, MetadataResponse, Request,
    Response,
};

use crate::error::CliError;
use crate::rpc::call;
use crate::table;

/// Asks brokers about the cluster.
#[derive(Debug, Clone)]
pub struct Admin {
    bootstrap: Vec<String>,
    client_id: String,
    timeout: Duration,
}

/// The offset range of one partition, or why it could not be read.
#[derive(Debug)]
pub struct PartitionOffsets {
    /// Partition id.
    pub partition: i32,
    /// The range, or the error its leader (or finding it) gave.
    pub range: Result<OffsetRange, CliError>,
}

/// Earliest and latest offset of a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetRange {
    /// First offset still stored.
    pub earliest: i64,
    /// Offset the next message will get (the high watermark).
    pub latest: i64,
}

impl Admin {
    /// An admin client that bootstraps from `bootstrap` (`host:port` list).
    pub fn new(bootstrap: Vec<String>, client_id: String, timeout: Duration) -> Self {
        Self {
            bootstrap,
            client_id,
            timeout,
        }
    }

    /// Metadata for `topics` (all topics if empty), from the first bootstrap
    /// broker that answers.
    pub async fn metadata(&self, topics: &[String]) -> Result<MetadataResponse, CliError> {
        let request = Request::Metadata(MetadataRequest {
            topics: topics.to_vec(),
        });
        for addr in &self.bootstrap {
            if let Ok(Response::Metadata(metadata)) =
                call(addr, &self.client_id, &request, self.timeout).await
            {
                return Ok(metadata);
            }
        }
        Err(CliError::NoBrokerAvailable)
    }

    /// Creates `topic` with `partitions` partitions through the first
    /// bootstrap broker that answers (contract section 11).
    ///
    /// The name and count are checked here first, with the same rules as the
    /// broker, so a bad request fails without contacting anyone. A retry on
    /// the next broker after a lost response can report [`CliError::TopicExists`]
    /// for a topic the first attempt created.
    pub async fn create_topic(&self, topic: &str, partitions: i32) -> Result<(), CliError> {
        let body = CreateTopicRequest {
            topic: topic.to_owned(),
            partitions,
        };
        body.validate().map_err(|code| match code {
            ErrorCode::InvalidPartitions => CliError::InvalidPartitionCount(partitions),
            _ => CliError::InvalidTopicName(topic.to_owned()),
        })?;
        let request = Request::CreateTopic(body);
        for addr in &self.bootstrap {
            let Ok(response) = call(addr, &self.client_id, &request, self.timeout).await else {
                continue;
            };
            return match response {
                Response::CreateTopic(r) => match r.error {
                    ErrorCode::None => Ok(()),
                    ErrorCode::TopicAlreadyExists => Err(CliError::TopicExists(topic.to_owned())),
                    code => Err(CliError::Broker {
                        code,
                        context: format!("CreateTopic {topic:?}"),
                    }),
                },
                _ => Err(CliError::UnexpectedResponse),
            };
        }
        Err(CliError::NoBrokerAvailable)
    }

    /// Earliest and latest offset of every partition of `topic` (or of just
    /// `only`), asked of each partition's leader, sorted by partition.
    ///
    /// A partition that cannot be read (no leader, a broker error, its
    /// leader not answering) gets its error in its own entry and the others
    /// are still asked. `Err` means no partition was asked: no bootstrap
    /// broker answered, or the topic or `only` does not exist.
    pub async fn offsets(
        &self,
        topic: &str,
        only: Option<i32>,
    ) -> Result<Vec<PartitionOffsets>, CliError> {
        let metadata = self.metadata(&[topic.to_owned()]).await?;
        let partitions = metadata
            .topics
            .iter()
            .find(|t| t.name == topic)
            .ok_or_else(|| CliError::UnknownTopic(topic.to_owned()))?
            .partitions
            .iter()
            .map(|p| p.id)
            .filter(|id| only.is_none_or(|wanted| wanted == *id));
        let mut ids: Vec<i32> = partitions.collect();
        ids.sort_unstable();
        if let (Some(partition), true) = (only, ids.is_empty()) {
            return Err(CliError::UnknownPartition {
                topic: topic.to_owned(),
                partition,
            });
        }
        let mut out = Vec::with_capacity(ids.len());
        for partition in ids {
            out.push(PartitionOffsets {
                partition,
                range: self.range(&metadata, topic, partition).await,
            });
        }
        Ok(out)
    }

    /// Both ends of one partition; stops at the first error.
    async fn range(
        &self,
        metadata: &MetadataResponse,
        topic: &str,
        partition: i32,
    ) -> Result<OffsetRange, CliError> {
        Ok(OffsetRange {
            earliest: self
                .list_offset(metadata, topic, partition, ListOffsetsRequest::EARLIEST)
                .await?,
            latest: self
                .list_offset(metadata, topic, partition, ListOffsetsRequest::LATEST)
                .await?,
        })
    }

    /// One ListOffsets call to the partition's leader.
    async fn list_offset(
        &self,
        metadata: &MetadataResponse,
        topic: &str,
        partition: i32,
        time: i64,
    ) -> Result<i64, CliError> {
        let leader = metadata
            .leader_of(topic, partition)
            .ok_or_else(|| CliError::NoLeader {
                topic: topic.to_owned(),
                partition,
            })?;
        let addr = format!("{}:{}", leader.host, leader.port);
        let request = Request::ListOffsets(ListOffsetsRequest {
            topic: topic.to_owned(),
            partition,
            time,
        });
        match call(&addr, &self.client_id, &request, self.timeout).await? {
            Response::ListOffsets(r) if r.error.is_ok() => Ok(r.offset),
            Response::ListOffsets(r) => Err(CliError::Broker {
                code: r.error,
                context: format!("ListOffsets {topic}/{partition}"),
            }),
            _ => Err(CliError::UnexpectedResponse),
        }
    }
}

/// Brokers, then every partition of every topic with its leader, sorted.
pub fn topics_report(metadata: &MetadataResponse) -> String {
    let mut brokers: Vec<_> = metadata.brokers.iter().collect();
    brokers.sort_by_key(|b| b.id);
    let broker_rows: Vec<Vec<String>> = brokers
        .iter()
        .map(|b| vec![b.id.to_string(), format!("{}:{}", b.host, b.port)])
        .collect();

    let mut topics: Vec<_> = metadata.topics.iter().collect();
    topics.sort_by(|a, b| a.name.cmp(&b.name));
    let mut partition_rows = Vec::new();
    for topic in topics {
        let mut partitions = topic.partitions.clone();
        partitions.sort_by_key(|p| p.id);
        for p in partitions {
            let leader = p
                .leader()
                .map_or_else(|| "none".to_owned(), |id| id.to_string());
            partition_rows.push(vec![topic.name.clone(), p.id.to_string(), leader]);
        }
    }
    format!(
        "{}\n{}",
        table::render(&["BROKER", "ADDRESS"], &broker_rows),
        table::render(&["TOPIC", "PARTITION", "LEADER"], &partition_rows)
    )
}

/// One row per partition, in the order given: earliest, latest, and how
/// many messages that is; or, for a partition that could not be read, its
/// error in place of those three.
pub fn offsets_report(topic: &str, offsets: &[PartitionOffsets]) -> String {
    let rows: Vec<Vec<String>> = offsets
        .iter()
        .map(|o| {
            let mut row = vec![topic.to_owned(), o.partition.to_string()];
            match &o.range {
                Ok(r) => row.extend([
                    r.earliest.to_string(),
                    r.latest.to_string(),
                    (r.latest - r.earliest).to_string(),
                ]),
                Err(e) => row.push(row_error(e)),
            }
            row
        })
        .collect();
    table::render(
        &["TOPIC", "PARTITION", "EARLIEST", "LATEST", "MESSAGES"],
        &rows,
    )
}

/// A partition's error as its row shows it: without the topic and
/// partition, which the row already names.
fn row_error(error: &CliError) -> String {
    match error {
        CliError::Broker { code, .. } => format!("broker error {} ({code:?})", code.code()),
        CliError::NoLeader { .. } => "no leader".to_owned(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use mk_protocol::{BrokerMetadata, PartitionMetadata, TopicMetadata};

    use super::*;

    #[test]
    fn topics_report_sorts_and_marks_missing_leaders() {
        let metadata = MetadataResponse {
            brokers: vec![
                BrokerMetadata {
                    id: 2,
                    host: "b".into(),
                    port: 2,
                },
                BrokerMetadata {
                    id: 1,
                    host: "a".into(),
                    port: 1,
                },
            ],
            topics: vec![
                TopicMetadata {
                    name: "stats".into(),
                    partitions: vec![PartitionMetadata { id: 0, leader: 2 }],
                },
                TopicMetadata {
                    name: "chat".into(),
                    partitions: vec![
                        PartitionMetadata {
                            id: 1,
                            leader: PartitionMetadata::NO_LEADER,
                        },
                        PartitionMetadata { id: 0, leader: 1 },
                    ],
                },
            ],
        };
        assert_eq!(
            topics_report(&metadata),
            "BROKER  ADDRESS\n\
             1       a:1\n\
             2       b:2\n\
             \n\
             TOPIC  PARTITION  LEADER\n\
             chat   0          1\n\
             chat   1          none\n\
             stats  0          2\n"
        );
    }

    #[test]
    fn offsets_report_counts_messages() {
        let report = offsets_report(
            "chat",
            &[PartitionOffsets {
                partition: 0,
                range: Ok(OffsetRange {
                    earliest: 5,
                    latest: 12,
                }),
            }],
        );
        assert_eq!(
            report,
            "TOPIC  PARTITION  EARLIEST  LATEST  MESSAGES\n\
             chat   0          5         12      7\n"
        );
    }

    #[test]
    fn offsets_report_shows_errors_in_their_rows() {
        let ok = |partition, earliest, latest| PartitionOffsets {
            partition,
            range: Ok(OffsetRange { earliest, latest }),
        };
        let report = offsets_report(
            "chat",
            &[
                ok(0, 0, 3),
                PartitionOffsets {
                    partition: 1,
                    range: Err(CliError::Broker {
                        code: ErrorCode::Unknown,
                        context: "ListOffsets chat/1".to_owned(),
                    }),
                },
                PartitionOffsets {
                    partition: 2,
                    range: Err(CliError::NoLeader {
                        topic: "chat".to_owned(),
                        partition: 2,
                    }),
                },
                PartitionOffsets {
                    partition: 3,
                    range: Err(CliError::Timeout),
                },
                ok(4, 2, 10),
            ],
        );
        // The errors do not widen the EARLIEST column of the other rows.
        assert_eq!(
            report,
            "TOPIC  PARTITION  EARLIEST  LATEST  MESSAGES\n\
             chat   0          0         3       3\n\
             chat   1          broker error -1 (Unknown)\n\
             chat   2          no leader\n\
             chat   3          timed out waiting for the broker\n\
             chat   4          2         10      8\n"
        );
    }

    #[tokio::test]
    async fn metadata_without_brokers_fails() {
        let admin = Admin::new(vec![], "t".into(), Duration::from_secs(1));
        assert!(matches!(
            admin.metadata(&[]).await,
            Err(CliError::NoBrokerAvailable)
        ));
    }

    #[tokio::test]
    async fn create_topic_checks_before_contacting_brokers() {
        // No brokers at all: a bad request must fail on its own rules,
        // not with NoBrokerAvailable.
        let admin = Admin::new(vec![], "t".into(), Duration::from_secs(1));
        for bad in ["chat room", "Chat", ".", ".."] {
            assert!(matches!(
                admin.create_topic(bad, 1).await,
                Err(CliError::InvalidTopicName(name)) if name == bad
            ));
        }
        assert!(matches!(
            admin.create_topic("chat", 0).await,
            Err(CliError::InvalidPartitionCount(0))
        ));
        assert!(matches!(
            admin.create_topic("chat", 1).await,
            Err(CliError::NoBrokerAvailable)
        ));
    }
}
