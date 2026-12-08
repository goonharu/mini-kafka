//! Which partitions this broker serves, and their logs (D11, D12).
//!
//! Placement never changes after a topic is created (D11), so once etcd has
//! said "partition p is placed on me" that stays true for the life of the
//! process. The open log is therefore the cache:
//!
//! 1. `LogManager::get` finds a log: it is ours, no etcd call.
//! 2. Otherwise check the name (D9) and partition number locally: a name that
//!    cannot exist is error 3 without asking etcd.
//! 3. Read the partition's placement key: missing → 3
//!    (UNKNOWN_TOPIC_OR_PARTITION), another broker → 6
//!    (NOT_LEADER_FOR_PARTITION), etcd failing → -1.
//! 4. Ours: create the log lazily with `LogManager::get_or_create`, on the
//!    blocking pool (it creates files and fsyncs directories, D8).
//!    `get_or_create` re-checks under its write lock, so two first requests
//!    racing for the same partition get the same `Log` and create it once.
//!
//! So the hot path never touches etcd, and an etcd outage does not stop
//! partitions that are already open.

use std::sync::Arc;

use mk_protocol::ErrorCode;
use mk_storage::{Log, LogManager, StorageError, validate_topic_name};

use crate::cluster::Cluster;

/// This broker's partitions: ownership checks and their logs.
#[derive(Debug, Clone)]
pub struct Partitions {
    broker_id: i32,
    cluster: Cluster,
    logs: Arc<LogManager>,
}

impl Partitions {
    /// Partitions of broker `broker_id`, placed per `cluster`, stored in `logs`.
    pub fn new(broker_id: i32, cluster: Cluster, logs: Arc<LogManager>) -> Partitions {
        Partitions {
            broker_id,
            cluster,
            logs,
        }
    }

    /// The log of `topic`/`partition` if this broker serves it, else the
    /// error code to answer with (3, 6, or -1; see the module docs).
    pub async fn log(&self, topic: &str, partition: i32) -> Result<Arc<Log>, ErrorCode> {
        if let Some(log) = self.logs.get(topic, partition) {
            return Ok(log);
        }
        if partition < 0 || validate_topic_name(topic).is_err() {
            return Err(ErrorCode::UnknownTopicOrPartition);
        }
        let placed = self
            .cluster
            .placement(topic, partition)
            .await
            .map_err(|e| {
                tracing::warn!(topic, partition, "placement read from etcd failed: {e}");
                ErrorCode::Unknown
            })?;
        check_placement(placed, self.broker_id)?;
        open_owned(Arc::clone(&self.logs), topic, partition).await
    }
}

/// The ownership rule: `placed` is the partition's placement from etcd
/// (`None` = no such partition), `me` this broker's id.
pub fn check_placement(placed: Option<i32>, me: i32) -> Result<(), ErrorCode> {
    match placed {
        None => Err(ErrorCode::UnknownTopicOrPartition),
        Some(broker) if broker != me => Err(ErrorCode::NotLeaderForPartition),
        Some(_) => Ok(()),
    }
}

/// Opens (creating it if needed) the log of a partition this broker owns,
/// with `get_or_create` on the blocking pool. Race-safe: concurrent calls
/// for one partition all get the same `Log`, created once.
pub async fn open_owned(
    logs: Arc<LogManager>,
    topic: &str,
    partition: i32,
) -> Result<Arc<Log>, ErrorCode> {
    let name = topic.to_owned();
    match tokio::task::spawn_blocking(move || logs.get_or_create(&name, partition)).await {
        Ok(Ok(log)) => Ok(log),
        Ok(Err(e)) => {
            tracing::error!(topic, partition, "cannot open partition log: {e}");
            Err(storage_error_code(&e))
        }
        Err(e) => {
            tracing::error!(topic, partition, "opening partition log panicked: {e}");
            Err(ErrorCode::Unknown)
        }
    }
}

/// The wire error code for a storage error: 1, 2, 10, or -1 for the rest
/// (I/O, a failed log, bad config).
pub fn storage_error_code(e: &StorageError) -> ErrorCode {
    ErrorCode::from_code(e.error_code())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mk_storage::LogConfig;

    #[test]
    fn placement_rule() {
        assert_eq!(
            check_placement(None, 1),
            Err(ErrorCode::UnknownTopicOrPartition)
        );
        assert_eq!(
            check_placement(Some(2), 1),
            Err(ErrorCode::NotLeaderForPartition)
        );
        assert_eq!(check_placement(Some(1), 1), Ok(()));
    }

    #[test]
    fn storage_codes() {
        let io = StorageError::Io(std::io::Error::other("disk"));
        assert_eq!(storage_error_code(&io), ErrorCode::Unknown);
        let big = StorageError::MessageTooLarge { size: 2, max: 1 };
        assert_eq!(storage_error_code(&big), ErrorCode::MessageTooLarge);
    }

    /// Many first requests for one partition at once: one log, created once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_first_requests_share_one_log() {
        let dir = tempfile::tempdir().unwrap();
        let logs = Arc::new(LogManager::open(dir.path(), LogConfig::default()).unwrap());
        let tasks: Vec<_> = (0..16)
            .map(|_| {
                let logs = Arc::clone(&logs);
                tokio::spawn(async move { open_owned(logs, "chat", 4).await.unwrap() })
            })
            .collect();
        let mut opened = Vec::new();
        for task in tasks {
            opened.push(task.await.unwrap());
        }
        assert!(opened.iter().all(|log| Arc::ptr_eq(log, &opened[0])));
        // A second create would have failed (segment files are create-new),
        // so every caller succeeding on one Arc means exactly one create.
        let files: Vec<_> = std::fs::read_dir(dir.path().join("chat-4"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(files.len(), 2, "{files:?}"); // one .log + one .index
        assert!(Arc::ptr_eq(&logs.get("chat", 4).unwrap(), &opened[0]));
    }

    #[tokio::test]
    async fn open_owned_reports_storage_errors() {
        let dir = tempfile::tempdir().unwrap();
        let logs = Arc::new(LogManager::open(dir.path(), LogConfig::default()).unwrap());
        // Not reachable through `Partitions::log` (names are checked first),
        // but `open_owned` itself must still answer, not panic.
        let err = open_owned(logs, "Bad", 0).await.unwrap_err();
        assert_eq!(err, ErrorCode::Unknown);
    }
}
