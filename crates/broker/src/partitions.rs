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
//!
//! **Reopened logs** (found in `data_dir` at startup, PLAN §5 stretch 2) are
//! checked against etcd **once**, on their first request, before step 1
//! trusts them: etcd may have been reset since they were written, and the
//! topic created again with another placement. Placed elsewhere → 6, missing
//! → 3, etcd down → -1, and the check is retried on the next request; their
//! files are never touched. Placed on us → trusted from then on.
//!
//! A partition whose log failed to reopen answers -1 (storage refuses it);
//! that is logged at warn per request, the error itself once at startup.

use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex};

use mk_protocol::ErrorCode;
use mk_storage::{Log, LogManager, StorageError, validate_topic_name};

use crate::cluster::Cluster;

/// This broker's partitions: ownership checks and their logs.
#[derive(Debug, Clone)]
pub struct Partitions {
    broker_id: i32,
    cluster: Cluster,
    logs: Arc<LogManager>,
    /// Partitions found in `data_dir` at startup and not yet confirmed as
    /// ours by etcd. Shrinks as they are checked.
    unchecked: Arc<Mutex<HashSet<(String, i32)>>>,
}

impl Partitions {
    /// Partitions of broker `broker_id`, placed per `cluster`, stored in
    /// `logs`. Every partition directory already in the log manager's
    /// `data_dir` (a reopened log, or one that failed to reopen) is marked
    /// for a one-time etcd check.
    pub fn new(broker_id: i32, cluster: Cluster, logs: Arc<LogManager>) -> Partitions {
        let unchecked = partition_dirs(logs.data_dir());
        if !unchecked.is_empty() {
            tracing::info!(
                partitions = unchecked.len(),
                "reopened partitions will be checked against etcd on first use"
            );
        }
        Partitions {
            broker_id,
            cluster,
            logs,
            unchecked: Arc::new(Mutex::new(unchecked)),
        }
    }

    /// The log of `topic`/`partition` if this broker serves it, else the
    /// error code to answer with (3, 6, or -1; see the module docs).
    pub async fn log(&self, topic: &str, partition: i32) -> Result<Arc<Log>, ErrorCode> {
        if let Some(log) = self.logs.get(topic, partition) {
            if !self.is_unchecked(topic, partition) {
                return Ok(log);
            }
            self.check(topic, partition).await?;
            self.lock_unchecked().remove(&(topic.to_owned(), partition));
            tracing::info!(topic, partition, "reopened partition confirmed by etcd");
            return Ok(log);
        }
        if partition < 0 || validate_topic_name(topic).is_err() {
            return Err(ErrorCode::UnknownTopicOrPartition);
        }
        self.check(topic, partition).await?;
        open_owned(Arc::clone(&self.logs), topic, partition).await
    }

    /// Reads the partition's placement from etcd and applies
    /// [`check_placement`]; etcd failing is -1.
    async fn check(&self, topic: &str, partition: i32) -> Result<(), ErrorCode> {
        let placed = self
            .cluster
            .placement(topic, partition)
            .await
            .map_err(|e| {
                tracing::warn!(topic, partition, "placement read from etcd failed: {e}");
                ErrorCode::Unknown
            })?;
        check_placement(placed, self.broker_id)
    }

    fn is_unchecked(&self, topic: &str, partition: i32) -> bool {
        let unchecked = self.lock_unchecked();
        // Cheap once every reopened partition has been checked.
        !unchecked.is_empty() && unchecked.contains(&(topic.to_owned(), partition))
    }

    fn lock_unchecked(&self) -> std::sync::MutexGuard<'_, HashSet<(String, i32)>> {
        // A poisoned set is still a valid set: only single inserts/removes.
        self.unchecked.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// The `<topic>-<partition>` directories in `data_dir` (split on the last
/// `-`, D9 topic names), the same names storage reopens. Unreadable
/// `data_dir`: none (storage has already failed to open it then).
pub fn partition_dirs(data_dir: &Path) -> HashSet<(String, i32)> {
    let Ok(entries) = std::fs::read_dir(data_dir) else {
        return HashSet::new();
    };
    entries
        .filter_map(|entry| {
            let entry = entry.ok()?;
            if !entry.file_type().ok()?.is_dir() {
                return None;
            }
            let name = entry.file_name().into_string().ok()?;
            let (topic, partition) = name.rsplit_once('-')?;
            if partition.is_empty() || !partition.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            validate_topic_name(topic).ok()?;
            Some((topic.to_owned(), partition.parse().ok()?))
        })
        .collect()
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
            // A partition that failed to reopen ends up here on every
            // request; storage logged the error itself at startup.
            tracing::warn!(topic, partition, "cannot open partition log: {e}");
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

    #[test]
    fn partition_dirs_finds_what_storage_reopens() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["chat-0", "chat-room-12", "Bad-0", "x-", "x-+1", "nodash"] {
            std::fs::create_dir(dir.path().join(name)).unwrap();
        }
        std::fs::write(dir.path().join("chat-1"), b"a file").unwrap();
        std::fs::write(dir.path().join("broker.id"), b"1").unwrap();
        let found = partition_dirs(dir.path());
        let expected: HashSet<(String, i32)> =
            [("chat".to_owned(), 0), ("chat-room".to_owned(), 12)].into();
        assert_eq!(found, expected);
        assert!(partition_dirs(&dir.path().join("missing")).is_empty());
    }

    /// Reopened logs are not served until etcd confirms them (etcd is down
    /// here, so: -1, files untouched); logs created after startup are.
    #[tokio::test]
    async fn reopened_logs_wait_for_etcd_new_ones_do_not() {
        use etcd_client::{Client, ConnectOptions};
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let logs = LogManager::open(dir.path(), LogConfig::default()).unwrap();
        let mut set = producer_set();
        logs.get_or_create("chat", 0)
            .unwrap()
            .append(&mut set)
            .unwrap();
        drop(logs);

        let logs = Arc::new(LogManager::open(dir.path(), LogConfig::default()).unwrap());
        let options = ConnectOptions::new()
            .with_connect_timeout(Duration::from_millis(200))
            .with_timeout(Duration::from_millis(200));
        let client = Client::connect(["127.0.0.1:1"], Some(options))
            .await
            .unwrap();
        let cluster = Cluster::with_root(client, "/mk-unit/");
        let partitions = Partitions::new(1, cluster, Arc::clone(&logs));

        assert_eq!(
            partitions.log("chat", 0).await.unwrap_err(),
            ErrorCode::Unknown
        );
        assert_eq!(logs.get("chat", 0).unwrap().high_watermark(), 1);
        // Still unchecked: the next request asks etcd again.
        assert!(partitions.is_unchecked("chat", 0));

        // Created after startup (by this process): trusted, no etcd call.
        logs.get_or_create("chat", 1).unwrap();
        assert!(partitions.log("chat", 1).await.is_ok());
    }

    /// One valid message set as a producer sends it.
    fn producer_set() -> Vec<u8> {
        let mut buf = Vec::new();
        mk_protocol::encode_message_set(
            &mut buf,
            &[mk_protocol::Message {
                offset: 0,
                timestamp: 1_765_000_000_000,
                key: None,
                value: Some(bytes::Bytes::from_static(b"kept")),
            }],
        )
        .unwrap();
        buf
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
