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
    logs: RwLock<HashMap<(String, i32), Arc<Log>>>,
    /// Partitions whose log failed to reopen at `open`, with the reason.
    /// Fixed after `open`: they stay failed until the broker restarts.
    failed: HashMap<(String, i32), String>,
}

impl std::fmt::Debug for LogManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.read_logs().len();
        f.debug_struct("LogManager")
            .field("data_dir", &self.data_dir)
            .field("config", &self.config)
            .field("logs", &count)
            .field("failed", &self.failed.len())
            .finish_non_exhaustive()
    }
}

impl LogManager {
    /// Opens `data_dir` (created if missing) and **reopens every partition
    /// log in it** (§9; see `Log::open`: sealed segments trusted, the active
    /// segment scanned, a torn tail truncated). Every log it creates or
    /// reopens uses `config`.
    ///
    /// A partition whose log fails to reopen (a file that cannot be opened,
    /// corruption before the active segment's tail) is logged at error level
    /// and recorded as failed; the others load normally. A failed partition
    /// is not in [`LogManager::get`], and [`LogManager::get_or_create`]
    /// refuses it with `Io` (the broker answers -1) instead of creating a
    /// fresh log over its files. Its files are left untouched.
    ///
    /// Fails as a whole only if `config` is invalid or `data_dir` itself
    /// cannot be created or listed. Entries that are not `<topic>-<partition>`
    /// directories (stray files, unrelated directories) are ignored.
    pub fn open(data_dir: &Path, config: LogConfig) -> Result<LogManager> {
        config.validate()?;
        fs::create_dir_all(data_dir)?;
        let mut logs = HashMap::new();
        let mut failed = HashMap::new();
        for entry in fs::read_dir(data_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some((topic, partition)) = name.to_str().and_then(parse_partition_dir_name) else {
                continue;
            };
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let key = (topic.to_owned(), partition);
            match Log::open(&entry.path(), config.clone()) {
                Ok(log) => {
                    logs.insert(key, Arc::new(log));
                }
                Err(e) => {
                    tracing::error!(
                        topic, partition, error = %e,
                        "cannot reopen partition log; it answers errors until fixed and restarted"
                    );
                    // Keep the bare cause: get_or_create wraps it in Io again.
                    let reason = match &e {
                        StorageError::Io(io) => io.to_string(),
                        other => other.to_string(),
                    };
                    failed.insert(key, reason);
                }
            }
        }
        if !logs.is_empty() || !failed.is_empty() {
            tracing::info!(
                data_dir = %data_dir.display(),
                reopened = logs.len(),
                failed = failed.len(),
                "reopened partition logs"
            );
        }
        Ok(LogManager {
            data_dir: data_dir.to_path_buf(),
            config,
            logs: RwLock::new(logs),
            failed,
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
    /// or a negative partition; nothing is created then. Fails with `Io` for
    /// a partition that failed to reopen at [`LogManager::open`]. Concurrent
    /// calls for the same partition all get the same `Log`.
    pub fn get_or_create(&self, topic: &str, partition: i32) -> Result<Arc<Log>> {
        if let Some(log) = self.get(topic, partition) {
            return Ok(log);
        }
        if let Some(reason) = self.failed.get(&(topic.to_owned(), partition)) {
            return Err(StorageError::Io(std::io::Error::other(format!(
                "partition log {topic}-{partition} failed to reopen at startup: {reason}"
            ))));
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
        let log = Arc::new(Log::create(&dir, self.config.clone())?);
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
    use crate::testing::message_set;
    use std::thread;

    fn open(dir: &Path) -> LogManager {
        LogManager::open(dir, LogConfig::default()).unwrap()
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
        let err = LogManager::open(tmp.path(), config).unwrap_err();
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
    fn open_reopens_partition_dirs_and_ignores_other_entries() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join(".DS_Store"), b"").unwrap();
        fs::write(tmp.path().join("broker.id"), b"1").unwrap();
        fs::create_dir(tmp.path().join("not a partition")).unwrap();
        fs::write(tmp.path().join("chat-0"), b"a file, not a dir").unwrap();
        let mgr = open(tmp.path());
        let log = mgr.get_or_create("chat", 1).unwrap();
        log.append(&mut message_set(&[b"a", b"b"])).unwrap();
        mgr.get_or_create("chat-room", 12).unwrap();
        drop((log, mgr));

        let mgr = open(tmp.path());
        assert_eq!(mgr.get("chat", 1).unwrap().high_watermark(), 2);
        assert_eq!(mgr.get("chat-room", 12).unwrap().high_watermark(), 0);
        assert!(mgr.get("chat", 0).is_none()); // the file named chat-0
        assert_eq!(mgr.read_logs().len(), 2);
        assert!(mgr.failed.is_empty());
        // Appends continue on the reopened log.
        let log = mgr.get_or_create("chat", 1).unwrap();
        assert_eq!(
            log.append(&mut message_set(&[b"c"])).unwrap().base_offset,
            2
        );
    }

    #[test]
    fn a_partition_that_fails_to_reopen_fails_alone() {
        let tmp = tempfile::tempdir().unwrap();
        let mgr = open(tmp.path());
        for partition in 0..3 {
            let log = mgr.get_or_create("chat", partition).unwrap();
            log.append(&mut message_set(&[b"one", b"two"])).unwrap();
        }
        drop(mgr);
        // Corrupt partition 1 before its tail: a bad CRC in its first message.
        let segment = tmp.path().join("chat-1").join("00000000000000000000.log");
        let mut bytes = fs::read(&segment).unwrap();
        bytes[20] ^= 1;
        fs::write(&segment, &bytes).unwrap();

        let mgr = open(tmp.path());
        assert_eq!(mgr.get("chat", 0).unwrap().high_watermark(), 2);
        assert_eq!(mgr.get("chat", 2).unwrap().high_watermark(), 2);
        assert!(mgr.get("chat", 1).is_none());
        let err = mgr.get_or_create("chat", 1).unwrap_err();
        assert!(matches!(err, StorageError::Io(_)), "{err}");
        assert_eq!(err.error_code(), -1);
        assert!(err.to_string().contains("failed to reopen"), "{err}");
        assert_eq!(
            err.to_string().matches("storage I/O error").count(),
            1,
            "{err}"
        );
        // Nothing was created over the old files, which are untouched.
        assert_eq!(fs::read(&segment).unwrap(), bytes);
        assert!(mgr.get("chat", 1).is_none());
        // Other partitions, new and old, keep working.
        mgr.get_or_create("chat", 3).unwrap();
        let log = mgr.get("chat", 0).unwrap();
        assert_eq!(
            log.append(&mut message_set(&[b"x"])).unwrap().base_offset,
            2
        );
    }

    #[test]
    fn unreadable_partition_dir_fails_alone() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let mgr = open(tmp.path());
        mgr.get_or_create("chat", 0).unwrap();
        mgr.get_or_create("chat", 1).unwrap();
        drop(mgr);
        let dir = tmp.path().join("chat-0");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o000)).unwrap();
        let readable = fs::read_dir(&dir).is_ok(); // true when tests run as root
        let mgr = open(tmp.path());
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(mgr.get("chat", 1).is_some());
        if !readable {
            assert!(mgr.get("chat", 0).is_none());
            assert!(mgr.get_or_create("chat", 0).is_err());
        }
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
