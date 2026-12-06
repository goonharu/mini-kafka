//! All of one broker's partition logs under one `data_dir` (storage contract
//! §2, §11).
//!
//! ```text
//! <data_dir>/<topic>-<partition>/00000000000000000000.log ...
//! ```
//!
//! The manager only maps `(topic, partition)` to an open [`Log`]. Which
//! partitions this broker should serve is the broker's business (etcd,
//! Track 2); storage creates a log when asked, and checks only that the name
//! can safely be a directory.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use crate::config::LogConfig;
use crate::error::{Result, StorageError};
use crate::log::Log;
use crate::stamp::OffsetStamper;

/// Longest allowed topic name, in bytes (storage.md §13, open question 6).
pub const MAX_TOPIC_NAME_LEN: usize = 200;

/// Checks a topic name against D9: 1 to 200 characters from lowercase
/// `[a-z0-9._-]`, and not `.` or `..`.
///
/// This keeps `<topic>-<partition>` a single, safe path component on Linux
/// and macOS: no `/`, no NUL, no way out of `data_dir`. Lowercase only, so
/// `Chat` and `chat` can never collide on a case-insensitive disk (macOS).
/// A `-` inside a topic is fine because the directory name is split on the
/// *last* `-`.
pub fn validate_topic_name(topic: &str) -> Result<()> {
    let fail = |why: &str| Err(StorageError::InvalidName(format!("topic {topic:?}: {why}")));
    if topic.is_empty() {
        return fail("empty");
    }
    if topic.len() > MAX_TOPIC_NAME_LEN {
        return fail("longer than 200 characters");
    }
    if topic == "." || topic == ".." {
        return fail("reserved path name");
    }
    if !topic
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
    {
        return fail("only a-z, 0-9, '.', '_' and '-' are allowed");
    }
    Ok(())
}

/// Directory name of a partition's log: `<topic>-<partition>` (§2).
pub fn partition_dir_name(topic: &str, partition: i32) -> String {
    format!("{topic}-{partition}")
}

/// Splits a partition directory name back into topic and partition, on the
/// last `-`. `None` if it is not a valid `<topic>-<partition>` name.
pub fn parse_partition_dir_name(name: &str) -> Option<(&str, i32)> {
    let (topic, partition) = name.rsplit_once('-')?;
    if !partition.bytes().all(|b| b.is_ascii_digit()) {
        return None; // also rejects "+3"
    }
    let partition: i32 = partition.parse().ok()?;
    validate_topic_name(topic).ok()?;
    Some((topic, partition))
}

/// One broker's logs. `Send + Sync`: share it with `Arc`.
pub struct LogManager {
    data_dir: PathBuf,
    config: LogConfig,
    stamper: Arc<dyn OffsetStamper>,
    logs: RwLock<HashMap<(String, i32), Arc<Log>>>,
}

impl std::fmt::Debug for LogManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.read_logs().len();
        f.debug_struct("LogManager")
            .field("data_dir", &self.data_dir)
            .field("config", &self.config)
            .field("logs", &count)
            .finish_non_exhaustive()
    }
}

impl LogManager {
    /// Opens `data_dir` (created if missing). Every log it creates uses
    /// `config` and `stamper`.
    ///
    /// Fails with `RecoveryNotSupported` if `data_dir` already holds a
    /// partition directory: reopening logs is crash recovery (§9, milestone
    /// M3). Other entries (stray files, unrelated directories) are ignored.
    pub fn open(
        data_dir: &Path,
        config: LogConfig,
        stamper: Arc<dyn OffsetStamper>,
    ) -> Result<LogManager> {
        config.validate()?;
        fs::create_dir_all(data_dir)?;
        for entry in fs::read_dir(data_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if entry.file_type()?.is_dir()
                && let Some(name) = name.to_str()
                && parse_partition_dir_name(name).is_some()
            {
                return Err(StorageError::RecoveryNotSupported(format!(
                    "{} already contains partition directory {name}",
                    data_dir.display()
                )));
            }
        }
        Ok(LogManager {
            data_dir: data_dir.to_path_buf(),
            config,
            stamper,
            logs: RwLock::new(HashMap::new()),
        })
    }

    /// The directory holding every partition directory.
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// The configuration every log is created with.
    pub fn config(&self) -> &LogConfig {
        &self.config
    }

    /// The log for `topic`/`partition`, if it has been created.
    pub fn get(&self, topic: &str, partition: i32) -> Option<Arc<Log>> {
        self.read_logs()
            .get(&(topic.to_owned(), partition))
            .cloned()
    }

    /// The log for `topic`/`partition`, created (empty, at offset 0) if it
    /// does not exist yet.
    ///
    /// Fails with `InvalidName` for a topic outside [`validate_topic_name`]
    /// or a negative partition; nothing is created then. Concurrent calls for
    /// the same partition all get the same `Log`.
    pub fn get_or_create(&self, topic: &str, partition: i32) -> Result<Arc<Log>> {
        if let Some(log) = self.get(topic, partition) {
            return Ok(log);
        }
        validate_topic_name(topic)?;
        if partition < 0 {
            return Err(StorageError::InvalidName(format!(
                "partition {partition} is negative"
            )));
        }
        let mut logs = self.logs.write().unwrap_or_else(|e| e.into_inner());
        // Another caller may have created it between our read and write lock.
        if let Some(log) = logs.get(&(topic.to_owned(), partition)) {
            return Ok(Arc::clone(log));
        }
        let dir = self.data_dir.join(partition_dir_name(topic, partition));
        let log = Arc::new(Log::create(
            &dir,
            self.config.clone(),
            Arc::clone(&self.stamper),
        )?);
        logs.insert((topic.to_owned(), partition), Arc::clone(&log));
        Ok(log)
    }

    fn read_logs(&self) -> std::sync::RwLockReadGuard<'_, HashMap<(String, i32), Arc<Log>>> {
        // A poisoned map is still a valid map: the only write is one insert
        // after the log was fully created.
        self.logs.read().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stamp::testing::{FakeStamper, message_set};
    use std::thread;

    fn open(dir: &Path) -> LogManager {
        LogManager::open(dir, LogConfig::default(), Arc::new(FakeStamper)).unwrap()
    }

    #[test]
    fn open_creates_data_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("broker-1");
        let mgr = open(&data_dir);
        assert!(data_dir.is_dir());
        assert_eq!(mgr.data_dir(), data_dir);
        assert_eq!(mgr.config(), &LogConfig::default());
        assert!(mgr.get("chat", 0).is_none());
    }

    #[test]
    fn open_rejects_invalid_config() {
        let tmp = tempfile::tempdir().unwrap();
        let config = LogConfig {
            segment_bytes: 0,
            ..Default::default()
        };
        let err = LogManager::open(tmp.path(), config, Arc::new(FakeStamper)).unwrap_err();
        assert!(matches!(err, StorageError::InvalidConfig(_)));
    }

    #[test]
    fn get_or_create_makes_the_partition_directory_once() {
        let tmp = tempfile::tempdir().unwrap();
        let mgr = open(tmp.path());
        let log = mgr.get_or_create("chat-room", 3).unwrap();
        assert_eq!(log.dir(), tmp.path().join("chat-room-3"));
        assert!(log.dir().join("00000000000000000000.log").exists());

        let again = mgr.get_or_create("chat-room", 3).unwrap();
        assert!(Arc::ptr_eq(&log, &again));
        assert!(Arc::ptr_eq(&log, &mgr.get("chat-room", 3).unwrap()));
        assert!(mgr.get("chat-room", 4).is_none());
        assert!(mgr.get("chat", 3).is_none());
    }

    #[test]
    fn partitions_are_independent() {
        let tmp = tempfile::tempdir().unwrap();
        let mgr = open(tmp.path());
        let a = mgr.get_or_create("chat", 0).unwrap();
        let b = mgr.get_or_create("chat", 1).unwrap();
        a.append(&mut message_set(&[b"x", b"y"])).unwrap();
        assert_eq!(a.high_watermark(), 2);
        assert_eq!(b.high_watermark(), 0);
        assert_eq!(b.append(&mut message_set(&[b"z"])).unwrap().base_offset, 0);
    }

    #[test]
    fn invalid_names_create_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let mgr = open(tmp.path());
        let long = "a".repeat(MAX_TOPIC_NAME_LEN + 1);
        for topic in [
            "",
            ".",
            "..",
            "a/b",
            "../x",
            "a b",
            "caf\u{e9}",
            "a\0b",
            "Chat",
            "CHAT",
            "chat.V2",
            &long,
        ] {
            let err = mgr.get_or_create(topic, 0).unwrap_err();
            assert!(matches!(err, StorageError::InvalidName(_)), "{topic:?}");
        }
        let err = mgr.get_or_create("chat", -1).unwrap_err();
        assert!(matches!(err, StorageError::InvalidName(_)));
        assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 0);
    }

    #[test]
    fn valid_topic_names() {
        let longest = "a".repeat(MAX_TOPIC_NAME_LEN);
        for topic in ["chat", "chat.v2", "a_b-c", "-", "...", "0", &longest] {
            validate_topic_name(topic).unwrap();
        }
    }

    #[test]
    fn partition_dir_names_round_trip() {
        // Partitions are never negative, so the last '-' is always the split:
        // "chat--1" is topic "chat-", partition 1.
        for (topic, partition) in [
            ("chat", 0),
            ("chat-room", 12),
            ("a-1", i32::MAX),
            ("chat-", 1),
        ] {
            let name = partition_dir_name(topic, partition);
            assert_eq!(parse_partition_dir_name(&name), Some((topic, partition)));
        }
        for name in [
            "chat",
            "chat-",
            "-3",
            "chat-x",
            "chat-+3",
            "a b-0",
            "Chat-0",
            "c-99999999999",
        ] {
            assert_eq!(parse_partition_dir_name(name), None, "{name}");
        }
    }

    #[test]
    fn open_refuses_existing_partition_dirs_but_ignores_other_entries() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join(".DS_Store"), b"").unwrap();
        fs::create_dir(tmp.path().join("not a partition")).unwrap();
        fs::write(tmp.path().join("chat-0"), b"a file, not a dir").unwrap();
        let mgr = open(tmp.path());
        mgr.get_or_create("chat", 1).unwrap();
        drop(mgr);

        let err =
            LogManager::open(tmp.path(), LogConfig::default(), Arc::new(FakeStamper)).unwrap_err();
        assert!(
            matches!(err, StorageError::RecoveryNotSupported(_)),
            "{err}"
        );
    }

    #[test]
    fn concurrent_get_or_create_returns_one_log() {
        let tmp = tempfile::tempdir().unwrap();
        let mgr = Arc::new(open(tmp.path()));
        let logs: Vec<Arc<Log>> = (0..8)
            .map(|_| {
                let mgr = Arc::clone(&mgr);
                thread::spawn(move || mgr.get_or_create("chat", 0).unwrap())
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|t| t.join().unwrap())
            .collect();
        for log in &logs[1..] {
            assert!(Arc::ptr_eq(&logs[0], log));
        }
        assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 1);
    }
}
