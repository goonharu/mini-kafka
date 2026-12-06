//! Cluster state in etcd, as the broker reads and writes it for Metadata and
//! CreateTopic (D10, D11, D12; etcd-keys.md §3, §4).
//!
//! ```text
//! <root>brokers/<broker_id>              ->  advertised host:port  (on a lease)
//! <root>topics/<topic>/partitions/<p>    ->  broker_id             (no lease)
//! ```
//!
//! `<root>` is [`ROOT`] (`/mk/`) in production; tests use their own root so
//! they cannot see each other or a running cluster.
//!
//! Numbers in keys are decimal text; etcd returns them in byte order (`10`
//! before `2`), so everything here parses and sorts numerically.

use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};

use etcd_client::{Client, Compare, CompareOp, GetOptions, Txn, TxnOp, TxnOpResponse};

/// Root of every Mini Kafka key (etcd-keys.md §2).
pub const ROOT: &str = "/mk/";

/// Most partitions a topic may have (D11; etcd's default `--max-txn-ops`).
pub const MAX_PARTITIONS: i32 = 128;

/// Longest topic name (D9).
pub const MAX_TOPIC_NAME_LEN: usize = 200;

/// Protocol error codes this module produces (D1: Kafka's numbers).
pub mod error_code {
    /// Unknown server error, e.g. etcd unreachable.
    pub const UNKNOWN: i16 = -1;
    /// INVALID_TOPIC_EXCEPTION: bad topic name.
    pub const INVALID_TOPIC: i16 = 17;
    /// TOPIC_ALREADY_EXISTS.
    pub const TOPIC_ALREADY_EXISTS: i16 = 36;
    /// INVALID_PARTITIONS: partition count outside 1 to 128.
    pub const INVALID_PARTITIONS: i16 = 37;
}

/// D9 topic-name check: 1 to 200 characters from lowercase `[a-z0-9._-]`,
/// not `.` or `..`. Same rule as `mk_storage::validate_topic_name` on #10;
/// switch to that once it merges.
pub fn is_valid_topic_name(topic: &str) -> bool {
    !topic.is_empty()
        && topic.len() <= MAX_TOPIC_NAME_LEN
        && topic != "."
        && topic != ".."
        && topic.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
}

/// Why CreateTopic failed. [`CreateTopicError::error_code`] gives the wire code.
#[derive(Debug, thiserror::Error)]
pub enum CreateTopicError {
    /// The name breaks D9 (error 17).
    #[error("invalid topic name {0:?}")]
    InvalidTopic(String),
    /// The partition count is outside 1 to 128 (error 37).
    #[error("invalid partition count {0}: must be 1 to {MAX_PARTITIONS}")]
    InvalidPartitions(i32),
    /// The topic exists already (error 36).
    #[error("topic {0:?} already exists")]
    AlreadyExists(String),
    /// No broker is registered, so there is nowhere to place partitions (error -1).
    #[error("no live broker to place partitions on")]
    NoLiveBrokers,
    /// etcd failed (error -1).
    #[error("etcd: {0}")]
    Etcd(#[from] etcd_client::Error),
}

impl CreateTopicError {
    /// The CreateTopic response error code (protocol §11).
    pub fn error_code(&self) -> i16 {
        match self {
            CreateTopicError::InvalidTopic(_) => error_code::INVALID_TOPIC,
            CreateTopicError::InvalidPartitions(_) => error_code::INVALID_PARTITIONS,
            CreateTopicError::AlreadyExists(_) => error_code::TOPIC_ALREADY_EXISTS,
            CreateTopicError::NoLiveBrokers | CreateTopicError::Etcd(_) => error_code::UNKNOWN,
        }
    }
}

/// A live broker, as Metadata reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerInfo {
    /// Broker id.
    pub id: i32,
    /// Host other machines connect to (IPv6 without brackets).
    pub host: String,
    /// Port.
    pub port: u16,
}

/// One partition in a Metadata answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionInfo {
    /// Partition id.
    pub id: i32,
    /// The placed broker if it is alive, else `-1` (D12: pinned partitions).
    pub leader: i32,
}

/// One topic in a Metadata answer; partitions sorted by id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicInfo {
    /// Topic name.
    pub name: String,
    /// Its partitions, sorted by id.
    pub partitions: Vec<PartitionInfo>,
}

/// Brokers and topics read at one etcd revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataView {
    /// The etcd revision both reads saw.
    pub revision: i64,
    /// Live brokers, sorted by id.
    pub brokers: Vec<BrokerInfo>,
    /// Requested topics that exist, sorted by name (or every topic).
    pub topics: Vec<TopicInfo>,
}

/// Parses an advertised `host:port` (`[v6]:port` for IPv6). `None` if malformed.
pub fn parse_host_port(addr: &str) -> Option<(String, u16)> {
    let (host, port) = addr.rsplit_once(':')?;
    let port: u16 = port.parse().ok().filter(|p| *p != 0)?;
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    (!host.is_empty()).then(|| (host.to_owned(), port))
}

/// Parses a decimal, non-negative `i32` as written in keys and values.
fn parse_id(text: &str) -> Option<i32> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// Round-robin placement (D11): partition `p` goes to
/// `brokers[(start + p) % brokers.len()]`. `brokers` must be sorted and
/// non-empty; `start` is taken modulo its length.
pub fn place(brokers: &[i32], partitions: i32, start: usize) -> Vec<i32> {
    let n = brokers.len();
    (0..partitions.max(0) as usize)
        .map(|p| brokers[(start + p) % n])
        .collect()
}

/// A random index below `n` (`n > 0`), from std's per-process random hash
/// keys, so no `rand` dependency is needed for one number.
fn random_below(n: usize) -> usize {
    let r = RandomState::new().hash_one(std::time::SystemTime::now());
    (r % n as u64) as usize
}

/// Cluster state under one key root. Cheap to clone.
#[derive(Clone)]
pub struct Cluster {
    client: Client,
    root: String,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl Cluster {
    /// Cluster state under [`ROOT`].
    pub fn new(client: Client) -> Cluster {
        Cluster::with_root(client, ROOT)
    }

    /// Cluster state under another root (tests). `root` must end in `/`.
    pub fn with_root(client: Client, root: &str) -> Cluster {
        debug_assert!(root.ends_with('/'));
        Cluster {
            client,
            root: root.to_owned(),
        }
    }

    fn brokers_prefix(&self) -> String {
        format!("{}brokers/", self.root)
    }

    fn topics_prefix(&self) -> String {
        format!("{}topics/", self.root)
    }

    fn partitions_prefix(&self, topic: &str) -> String {
        format!("{}topics/{topic}/partitions/", self.root)
    }

    /// The key of one partition's placement.
    pub fn partition_key(&self, topic: &str, partition: i32) -> String {
        format!("{}{partition}", self.partitions_prefix(topic))
    }

    /// Reads live brokers and topic placements at one revision and builds a
    /// Metadata answer. `topics` empty means all topics; requested topics
    /// that do not exist are left out (D1).
    pub async fn metadata(&self, topics: &[String]) -> Result<MetadataView, etcd_client::Error> {
        let txn = Txn::new().and_then([
            TxnOp::get(self.brokers_prefix(), Some(GetOptions::new().with_prefix())),
            TxnOp::get(self.topics_prefix(), Some(GetOptions::new().with_prefix())),
        ]);
        let resp = self.client.clone().txn(txn).await?;
        let revision = resp.header().map_or(0, |h| h.revision());
        let mut gets = resp.op_responses().into_iter().filter_map(|op| match op {
            TxnOpResponse::Get(get) => Some(get),
            _ => None,
        });
        let (Some(brokers), Some(placements)) = (gets.next(), gets.next()) else {
            return Ok(MetadataView {
                revision,
                brokers: Vec::new(),
                topics: Vec::new(),
            });
        };

        let brokers_prefix = self.brokers_prefix();
        let mut live: Vec<BrokerInfo> = brokers
            .kvs()
            .iter()
            .filter_map(|kv| {
                let key = kv.key_str().ok()?;
                let id = parse_id(key.strip_prefix(&brokers_prefix)?)?;
                let (host, port) = parse_host_port(kv.value_str().ok()?)?;
                Some(BrokerInfo { id, host, port })
            })
            .collect();
        live.sort_by_key(|b| b.id);

        // topic -> partition -> placed broker
        let topics_prefix = self.topics_prefix();
        let mut placed: BTreeMap<String, BTreeMap<i32, i32>> = BTreeMap::new();
        for kv in placements.kvs() {
            let Some((topic, partition, broker)) = (|| {
                let rest = kv.key_str().ok()?.strip_prefix(&topics_prefix)?;
                let (topic, p) = rest.split_once("/partitions/")?;
                Some((topic, parse_id(p)?, parse_id(kv.value_str().ok()?.trim())?))
            })() else {
                tracing::warn!(key = ?String::from_utf8_lossy(kv.key()), "skipping malformed topic key");
                continue;
            };
            if topics.is_empty() || topics.iter().any(|t| t == topic) {
                placed
                    .entry(topic.to_owned())
                    .or_default()
                    .insert(partition, broker);
            }
        }

        let topics = placed
            .into_iter()
            .map(|(name, partitions)| TopicInfo {
                name,
                partitions: partitions
                    .into_iter()
                    .map(|(id, broker)| PartitionInfo {
                        id,
                        leader: if live.binary_search_by_key(&broker, |b| b.id).is_ok() {
                            broker
                        } else {
                            -1
                        },
                    })
                    .collect(),
            })
            .collect();
        Ok(MetadataView {
            revision,
            brokers: live,
            topics,
        })
    }

    /// Creates `topic` with `partitions` partitions (D11): checks the name
    /// (D9) and count (1 to 128) before touching etcd, places partitions
    /// round-robin over the live brokers from a random start, and writes all
    /// keys in one transaction that fails if partition 0 exists.
    ///
    /// Returns the placement (index = partition, value = broker id).
    pub async fn create_topic(
        &self,
        topic: &str,
        partitions: i32,
    ) -> Result<Vec<i32>, CreateTopicError> {
        self.create_topic_with(topic, partitions, random_below)
            .await
    }

    /// [`Cluster::create_topic`] with a chosen start: `pick_start(n)`
    /// returns an index below `n`, the number of live brokers.
    pub async fn create_topic_with(
        &self,
        topic: &str,
        partitions: i32,
        pick_start: impl FnOnce(usize) -> usize,
    ) -> Result<Vec<i32>, CreateTopicError> {
        if !is_valid_topic_name(topic) {
            return Err(CreateTopicError::InvalidTopic(topic.to_owned()));
        }
        if !(1..=MAX_PARTITIONS).contains(&partitions) {
            return Err(CreateTopicError::InvalidPartitions(partitions));
        }
        let mut client = self.client.clone();
        let brokers = client
            .get(
                self.brokers_prefix(),
                Some(GetOptions::new().with_prefix().with_keys_only()),
            )
            .await?;
        let prefix = self.brokers_prefix();
        let mut live: Vec<i32> = brokers
            .kvs()
            .iter()
            .filter_map(|kv| parse_id(kv.key_str().ok()?.strip_prefix(&prefix)?))
            .collect();
        live.sort_unstable();
        if live.is_empty() {
            return Err(CreateTopicError::NoLiveBrokers);
        }
        let placement = place(&live, partitions, pick_start(live.len()) % live.len());

        // create_revision == 0: partition 0, so the topic, does not exist yet.
        let puts: Vec<TxnOp> = placement
            .iter()
            .enumerate()
            .map(|(p, broker)| {
                TxnOp::put(
                    self.partition_key(topic, p as i32),
                    broker.to_string(),
                    None,
                )
            })
            .collect();
        let txn = Txn::new()
            .when([Compare::create_revision(
                self.partition_key(topic, 0),
                CompareOp::Equal,
                0,
            )])
            .and_then(puts);
        if client.txn(txn).await?.succeeded() {
            tracing::info!(topic, partitions, ?placement, "topic created");
            Ok(placement)
        } else {
            Err(CreateTopicError::AlreadyExists(topic.to_owned()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_names_follow_d9() {
        let longest = "a".repeat(MAX_TOPIC_NAME_LEN);
        for ok in [
            "chat",
            "chat.v2",
            "a_b-c",
            "-",
            "...",
            "0",
            longest.as_str(),
        ] {
            assert!(is_valid_topic_name(ok), "{ok}");
        }
        let long = "a".repeat(MAX_TOPIC_NAME_LEN + 1);
        for bad in [
            "",
            ".",
            "..",
            "Chat",
            "a/b",
            "a b",
            "caf\u{e9}",
            long.as_str(),
        ] {
            assert!(!is_valid_topic_name(bad), "{bad}");
        }
    }

    #[test]
    fn placement_is_round_robin_from_start() {
        assert_eq!(place(&[1, 2, 3], 6, 0), [1, 2, 3, 1, 2, 3]);
        assert_eq!(place(&[1, 2, 3], 4, 2), [3, 1, 2, 3]);
        assert_eq!(place(&[5], 3, 0), [5, 5, 5]);
        assert_eq!(place(&[2, 10], 1, 1), [10]);
    }

    #[test]
    fn random_start_is_in_range_and_varies() {
        let starts: std::collections::HashSet<usize> = (0..200).map(|_| random_below(3)).collect();
        assert!(starts.iter().all(|s| *s < 3));
        assert!(starts.len() > 1, "always the same start: {starts:?}");
    }

    #[test]
    fn host_port_parsing() {
        assert_eq!(
            parse_host_port("broker1:9092"),
            Some(("broker1".into(), 9092))
        );
        assert_eq!(
            parse_host_port("[fd00::1]:9092"),
            Some(("fd00::1".into(), 9092))
        );
        for bad in ["broker1", ":9092", "b:0", "b:x", "[]:1"] {
            assert_eq!(parse_host_port(bad), None, "{bad}");
        }
    }

    #[test]
    fn ids_are_plain_decimal() {
        assert_eq!(parse_id("0"), Some(0));
        assert_eq!(parse_id("10"), Some(10));
        for bad in ["", "-1", "+1", "1a", "99999999999"] {
            assert_eq!(parse_id(bad), None, "{bad}");
        }
    }

    #[test]
    fn error_codes_match_protocol() {
        assert_eq!(CreateTopicError::InvalidTopic("X".into()).error_code(), 17);
        assert_eq!(CreateTopicError::InvalidPartitions(0).error_code(), 37);
        assert_eq!(CreateTopicError::AlreadyExists("x".into()).error_code(), 36);
        assert_eq!(CreateTopicError::NoLiveBrokers.error_code(), -1);
    }
}
