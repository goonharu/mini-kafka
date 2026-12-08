//! One partition's log: segments, append and read (storage contract §4–§7,
//! §10).
//!
//! # Concurrency (§10)
//!
//! - **One writer at a time:** `append` holds the writer `Mutex` for the
//!   whole append, from stamping offsets to publishing the result.
//! - **Readers never take the writer lock.** Everything a read needs is in one
//!   immutable [`LogEnd`] snapshot: `high_watermark`, the log start offset,
//!   the sealed segments and the active segment with its visible end position
//!   and its index view (buffer + number of valid entries). The writer
//!   builds a new snapshot after each append and swaps it into an
//!   `RwLock<Arc<LogEnd>>` *while still holding the writer lock*, so
//!   snapshots are published in order. A reader takes the read lock only to
//!   clone the `Arc`, then works on its snapshot with no lock at all.
//! - So a reader never sees a `high_watermark` without its end position (or
//!   the reverse), and never sees an index entry its snapshot does not cover.
//!   The `RwLock` release/acquire is also what makes the index slots written
//!   before publishing visible to readers (see `index` module docs).
//!
//! # Durability (D8)
//!
//! - **fsync before ack:** `append` writes the set, fsyncs the active segment
//!   (`sync_data`), and only then publishes the new high watermark. So a
//!   message a reader can see, and the broker acks, is on disk, and offsets
//!   never go backwards after a crash. The index is not fsynced per append:
//!   it can be rebuilt from the `.log`, and it is fsynced when its segment is
//!   sealed at a roll.
//! - **New files and directories:** after creating a segment and its index
//!   (at `create` and at each roll) the partition directory is fsynced, and
//!   at `create` also its parent (`data_dir`), which holds the new partition
//!   directory's entry.
//! - **A failed fsync fails the log.** After one, the OS may have dropped the
//!   dirty pages while still reporting later fsyncs as fine, so nothing
//!   written to this log can be acked honestly again. The append is rolled
//!   back, an error is logged naming the topic and partition, and every later
//!   append fails with `Io` until the broker restarts. Reads keep working:
//!   everything they can see was fsynced before it was published.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use bytes::Bytes;
use mk_protocol::assign_offsets;
use mk_protocol::message::LOG_OVERHEAD;
use tokio::sync::watch;

use crate::config::LogConfig;
use crate::error::{Result, StorageError};
use crate::index::{IndexMark, IndexView, OffsetIndex};
use crate::log_manager::parse_partition_dir_name;
use crate::recover;
use crate::segment::{self, INDEX_EXTENSION, LOG_EXTENSION, Segment};
#[cfg(test)]
use crate::testing;

/// Result of a successful [`Log::append`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendInfo {
    /// Offset given to the first message (the Produce `base_offset`).
    pub base_offset: i64,
    /// Offset given to the last message; `base_offset - 1` if `count` is 0.
    pub last_offset: i64,
    /// Number of messages appended.
    pub count: usize,
}

/// A byte range of one segment file, ready to be sent as a Fetch
/// `message_set` (§7). Holds no lock; the file handle stays valid even if
/// the segment is deleted meanwhile.
#[derive(Debug, Clone)]
pub struct ReadSlice {
    /// The segment file; its raw fd is what `sendfile` will use (M3).
    pub file: Arc<File>,
    /// Where the range starts: always the start of a message.
    pub position: u64,
    /// Length of the range; 0 means nothing new. May end inside a message
    /// (partial tail, protocol §6).
    pub len: u32,
    /// The high watermark from the same snapshot, for the Fetch response.
    pub high_watermark: i64,
}

impl ReadSlice {
    /// Copies the range into memory with `pread`. Used until `sendfile`
    /// arrives in M3, and by tests.
    pub fn read_bytes(&self) -> io::Result<Bytes> {
        let mut buf = vec![0; self.len as usize];
        self.file.read_exact_at(&mut buf, self.position)?;
        Ok(Bytes::from(buf))
    }
}

/// What a reader needs about one segment, frozen at snapshot time.
#[derive(Debug, Clone)]
struct SegmentView {
    base_offset: i64,
    file: Arc<File>,
    /// Bytes of this segment visible to readers.
    end: u64,
    index: IndexView,
}

/// The published state of the log (§10): one immutable snapshot.
#[derive(Debug)]
struct LogEnd {
    high_watermark: i64,
    log_start_offset: i64,
    /// Segments before the active one, by base offset. Shared between
    /// snapshots; replaced (not mutated) when a segment is rolled.
    sealed: Arc<BTreeMap<i64, SegmentView>>,
    active: SegmentView,
}

/// State only the writer touches.
#[derive(Debug)]
struct Writer {
    segment: Segment,
    index: OffsetIndex,
    next_offset: i64,
    log_start_offset: i64,
    sealed: Arc<BTreeMap<i64, SegmentView>>,
    /// Set after a failed fsync (D8): why the log refuses appends.
    failed: Option<String>,
}

impl Writer {
    fn snapshot(&self) -> LogEnd {
        LogEnd {
            high_watermark: self.next_offset,
            log_start_offset: self.log_start_offset,
            sealed: Arc::clone(&self.sealed),
            active: SegmentView {
                base_offset: self.segment.base_offset(),
                file: self.segment.file(),
                end: self.segment.size(),
                index: self.index.view(),
            },
        }
    }
}

/// One topic-partition's log. `Send + Sync`: share it with `Arc`.
pub struct Log {
    dir: PathBuf,
    /// Topic and partition, from the directory name, for log messages.
    topic: String,
    partition: i32,
    config: LogConfig,
    writer: Mutex<Writer>,
    end: RwLock<Arc<LogEnd>>,
    /// New-data notifier (§10): holds the high watermark, changed after each
    /// append that publishes messages.
    new_data: watch::Sender<i64>,
    /// Injected I/O failures, for tests of the failure paths.
    #[cfg(test)]
    faults: testing::Faults,
}

impl std::fmt::Debug for Log {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Log")
            .field("dir", &self.dir)
            .field("config", &self.config)
            .field("end", &self.snapshot())
            .finish_non_exhaustive()
    }
}

impl Log {
    /// Creates a new, empty log in `dir` (created if missing), starting at
    /// offset 0.
    ///
    /// The new segment and index files, and `dir` itself, are made durable
    /// with an fsync of `dir` and of its parent (D8). If that fails the two
    /// files are removed again (best effort), so a later call can retry.
    ///
    /// Fails with `RecoveryNotSupported` if `dir` already holds segments:
    /// reopening a log needs crash recovery (§9, milestone M3).
    pub fn create(dir: &Path, config: LogConfig) -> Result<Log> {
        config.validate()?;
        fs::create_dir_all(dir)?;
        for entry in fs::read_dir(dir)? {
            let name = entry?.file_name();
            if let Some(name) = name.to_str()
                && segment::parse_file_name(name, LOG_EXTENSION).is_some()
            {
                return Err(StorageError::RecoveryNotSupported(format!(
                    "{} already contains {name}",
                    dir.display()
                )));
            }
        }
        let segment = Segment::create(dir, 0)?;
        let index =
            match OffsetIndex::create(dir, 0, config.index_interval_bytes, config.index_capacity())
            {
                Ok(index) => index,
                Err(err) => {
                    let _ = fs::remove_file(segment.path());
                    return Err(err.into());
                }
            };
        if let Err(err) = sync_dir(dir).and_then(|()| sync_dir(parent_dir(dir))) {
            let _ = fs::remove_file(segment.path());
            let _ = fs::remove_file(index.path());
            return Err(err.into());
        }
        let writer = Writer {
            segment,
            index,
            next_offset: 0,
            log_start_offset: 0,
            sealed: Arc::new(BTreeMap::new()),
            failed: None,
        };
        Ok(Log::from_writer(dir, config, writer))
    }

    /// Reopens the log in `dir` after a restart (storage contract §9, PLAN §5
    /// stretch 2):
    ///
    /// 1. Lists the `.log` files by base offset and deletes `.index` files
    ///    that have no `.log` (left by a crash in the middle of a roll).
    /// 2. **Sealed segments** (all but the last) were fsynced at roll (D8)
    ///    and are trusted: each is opened with its index loaded as stored. A
    ///    sealed segment whose files fail to open or whose index is invalid
    ///    fails the whole open; recovery does not go beyond the active
    ///    segment.
    /// 3. **The active segment** is recovered (see `recover`): scanned whole,
    ///    a torn tail truncated, its index rebuilt.
    /// 4. The directory is fsynced, then the log start (first base offset),
    ///    next offset and high watermark are restored from the scan.
    ///
    /// A directory without any segment (a crash inside `create`) gets a
    /// fresh, empty log at offset 0.
    ///
    /// Fails with `Io(InvalidData)` on corruption before the active
    /// segment's tail, or with the I/O error of a file that cannot be
    /// opened; the caller fails only this partition.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "LogManager::open calls it in the next step")
    )]
    pub(crate) fn open(dir: &Path, config: LogConfig) -> Result<Log> {
        config.validate()?;
        let mut logs = Vec::new();
        let mut indexes = Vec::new();
        for entry in fs::read_dir(dir)? {
            let name = entry?.file_name();
            let Some(name) = name.to_str() else { continue };
            if let Some(base) = segment::parse_file_name(name, LOG_EXTENSION) {
                logs.push(base);
            } else if let Some(base) = segment::parse_file_name(name, INDEX_EXTENSION) {
                indexes.push(base);
            }
        }
        logs.sort_unstable();
        let mut removed = false;
        for base in indexes {
            if logs.binary_search(&base).is_err() {
                fs::remove_file(dir.join(segment::file_name(base, INDEX_EXTENSION)))?;
                removed = true;
            }
        }
        if removed {
            sync_dir(dir)?;
        }
        let Some((&active_base, sealed_bases)) = logs.split_last() else {
            return Log::create(dir, config);
        };

        let mut sealed = BTreeMap::new();
        for (i, &base) in sealed_bases.iter().enumerate() {
            let segment = Segment::open(dir, base)?;
            let index = OffsetIndex::open(
                dir,
                base,
                config.index_interval_bytes,
                segment.size(),
                config.index_capacity(),
            )?;
            // The next segment starts where this one ends: its index cannot
            // reach that far.
            let next_base = logs[i + 1];
            if let Some(last) = index.entries().last()
                && base + i64::from(last.relative_offset) >= next_base
            {
                return Err(corrupt_log(format!(
                    "{}: sealed segment {base} indexes offsets at or past the next segment {next_base}",
                    dir.display()
                )));
            }
            sealed.insert(
                base,
                SegmentView {
                    base_offset: base,
                    file: segment.file(),
                    end: segment.size(),
                    index: index.view(),
                },
            );
        }

        let recovered = recover::recover_active(dir, active_base, &config)?;
        sync_dir(dir)?;
        let log_start_offset = logs[0];
        let writer = Writer {
            segment: recovered.segment,
            index: recovered.index,
            next_offset: recovered.next_offset,
            log_start_offset,
            sealed: Arc::new(sealed),
            failed: None,
        };
        let log = Log::from_writer(dir, config, writer);
        if recovered.truncated > 0 {
            tracing::warn!(
                topic = %log.topic, partition = log.partition, segment = active_base,
                bytes = recovered.truncated,
                "reopen: truncated a torn tail (a write the crash interrupted, never acked)"
            );
        }
        tracing::info!(
            topic = %log.topic, partition = log.partition, segments = logs.len(),
            log_start_offset, high_watermark = recovered.next_offset,
            "reopened partition log"
        );
        Ok(log)
    }

    /// Wraps a ready writer state into a `Log` and publishes its first
    /// snapshot.
    fn from_writer(dir: &Path, config: LogConfig, writer: Writer) -> Log {
        let end = Arc::new(writer.snapshot());
        let (new_data, _) = watch::channel(end.high_watermark);
        let (topic, partition) = dir
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(parse_partition_dir_name)
            .map_or_else(
                || (dir.display().to_string(), -1),
                |(t, p)| (t.to_owned(), p),
            );
        Log {
            dir: dir.to_path_buf(),
            topic,
            partition,
            config,
            writer: Mutex::new(writer),
            end: RwLock::new(end),
            new_data,
            #[cfg(test)]
            faults: testing::Faults::default(),
        }
    }

    /// Subscribes to new data (§10): the receiver holds the high watermark
    /// and is marked changed each time an append publishes messages.
    ///
    /// For the broker's long-poll Fetch: when the requested offset equals the
    /// high watermark, await `changed()` (with the request's `max_wait_ms` as
    /// a timeout), then `read` again.
    ///
    /// - The value is updated only *after* the new snapshot is published, so
    ///   a `read` after a wakeup always sees the new messages.
    /// - Like any `watch` channel it keeps only the latest value: several
    ///   appends between two checks give one wakeup with the newest high
    ///   watermark. A reader compares it with its offset, never counts wakeups.
    /// - Rolls, rejected sets and empty sets do not change it.
    /// - When the `Log` is dropped, `changed()` returns an error: the waiter
    ///   should stop waiting.
    ///
    /// Works without a tokio runtime (only `tokio::sync`), so storage stays
    /// testable on plain threads.
    pub fn subscribe(&self) -> watch::Receiver<i64> {
        self.new_data.subscribe()
    }

    /// The partition directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The configuration this log runs with.
    pub fn config(&self) -> &LogConfig {
        &self.config
    }

    /// Offset of the next message to be written (ListOffsets latest, §3).
    pub fn high_watermark(&self) -> i64 {
        self.snapshot().high_watermark
    }

    /// Earliest offset still in the log (ListOffsets earliest, §3).
    pub fn log_start_offset(&self) -> i64 {
        self.snapshot().log_start_offset
    }

    /// Appends a produced message set (§4) and returns the offsets it got.
    ///
    /// Validates every message and stamps offsets with
    /// `mk_protocol::assign_offsets` (D4), under the writer lock; any invalid
    /// message rejects the whole set with `CorruptMessage` (error code 2).
    /// Then rejects any message above `max_message_bytes`, rolls to a new
    /// segment if the set would not fit in the active one (§6), writes the
    /// set, updates the index, **fsyncs the segment** and only then publishes
    /// the new end (D8). When this returns `Ok`, the messages are on disk and
    /// visible to readers; the broker may ack.
    ///
    /// On any error no messages are published and the segment and index are
    /// rolled back. A roll that completed before the error stays (the new,
    /// empty segment is already published); that changes no offsets.
    ///
    /// A failed fsync also fails the log: this and every later append return
    /// `Io` until the broker restarts (see the module docs).
    pub fn append(&self, message_set: &mut [u8]) -> Result<AppendInfo> {
        let mut guard = self.lock_writer()?;
        let w = &mut *guard;
        if let Some(reason) = &w.failed {
            return Err(StorageError::Io(io::Error::other(format!(
                "log {}-{} is failed ({reason}); restart the broker",
                self.topic, self.partition
            ))));
        }
        let base_offset = w.next_offset;
        // Byte range of each message within the set, from the same pass that
        // validated and stamped it: no second parse for the index.
        let ranges =
            assign_offsets(message_set, base_offset).map_err(StorageError::CorruptMessage)?;
        let count = ranges.len();
        if count == 0 {
            return Ok(AppendInfo {
                base_offset,
                last_offset: base_offset - 1,
                count: 0,
            });
        }
        for range in &ranges {
            check_message_size(range.len() as u64, self.config.max_message_bytes)?;
        }
        if needs_roll(
            w.segment.size(),
            message_set.len() as u64,
            self.config.segment_bytes,
        ) {
            self.roll(w)?;
        }

        let segment_mark = w.segment.size();
        let index_mark = w.index.mark();
        let position = w.segment.append(message_set)?;
        for (offset, range) in (base_offset..).zip(&ranges) {
            let (start, len) = (range.start as u64, range.len() as u64);
            if let Err(err) = w.index.on_append(offset, position + start, len) {
                // Nothing was fsynced or published: a plain rollback, and the
                // log stays usable (a failed truncate is overwritten later).
                let _ = self.rollback(w, segment_mark, index_mark);
                return Err(err.into());
            }
        }
        // D8: on disk before anyone can see it.
        if let Err(cause) = self.sync_segment(w) {
            let rollback = self.rollback(w, segment_mark, index_mark);
            self.fail(w, "append", &cause, Some(rollback));
            return Err(StorageError::Io(cause));
        }
        w.next_offset = base_offset + count as i64;
        self.publish(w.snapshot());
        // After publishing, still under the writer lock: waiters woken here
        // find the messages, and notifications go out in append order.
        // `send_replace` stores the value even when nobody is subscribed.
        self.new_data.send_replace(w.next_offset);
        Ok(AppendInfo {
            base_offset,
            last_offset: w.next_offset - 1,
            count,
        })
    }

    /// Returns the byte range starting at the message with `offset` (§7).
    ///
    /// - `offset == high_watermark`: an empty slice (nothing new yet).
    /// - Outside `log_start_offset..=high_watermark`: `OffsetOutOfRange`.
    /// - Otherwise up to `max_bytes` from that message to the visible end of
    ///   its segment; never crosses into the next segment, may end inside a
    ///   message. See [`read_len`] for the first-message rule.
    pub fn read(&self, offset: i64, max_bytes: u32) -> Result<ReadSlice> {
        let end = self.snapshot();
        if offset < end.log_start_offset || offset > end.high_watermark {
            return Err(StorageError::OffsetOutOfRange {
                requested: offset,
                start: end.log_start_offset,
                end: end.high_watermark,
            });
        }
        if offset == end.high_watermark {
            return Ok(ReadSlice {
                file: Arc::clone(&end.active.file),
                position: end.active.end,
                len: 0,
                high_watermark: end.high_watermark,
            });
        }
        let seg = if offset >= end.active.base_offset {
            &end.active
        } else {
            end.sealed
                .range(..=offset)
                .next_back()
                .map(|(_, s)| s)
                .ok_or_else(|| corrupt_log(format!("no segment holds offset {offset}")))?
        };
        let (position, first_len) = find_message(seg, offset)?;
        let len = read_len(
            max_bytes,
            first_len,
            seg.end - position,
            self.config.min_one_message,
        );
        Ok(ReadSlice {
            file: Arc::clone(&seg.file),
            position,
            len,
            high_watermark: end.high_watermark,
        })
    }

    /// Seals the active segment and starts a new one at `next_offset` (§6).
    /// Called with the writer lock held.
    ///
    /// The sealed segment and its index are fsynced first, so crash recovery
    /// (§9) can trust every segment but the last; after creating the new
    /// files, the partition directory is fsynced (D8). A failed fsync fails
    /// the log. If anything fails before the swap, the old segment stays
    /// active and nothing is published.
    /// On success the new snapshot (same high watermark, new empty active
    /// segment, old one in the sealed map) is published at once, so readers
    /// see the whole roll or none of it.
    fn roll(&self, w: &mut Writer) -> Result<()> {
        if let Err(cause) = self.sync_segment(w).and_then(|()| w.index.sync()) {
            self.fail(w, "roll", &cause, None);
            return Err(cause.into());
        }
        let base_offset = w.next_offset;
        let segment = Segment::create(&self.dir, base_offset)?;
        let index = match OffsetIndex::create(
            &self.dir,
            base_offset,
            self.config.index_interval_bytes,
            self.config.index_capacity(),
        ) {
            Ok(index) => index,
            Err(err) => {
                // Don't leave a .log without its .index behind.
                let _ = fs::remove_file(segment.path());
                return Err(err.into());
            }
        };
        if let Err(cause) = sync_dir(&self.dir) {
            let _ = fs::remove_file(segment.path());
            let _ = fs::remove_file(index.path());
            self.fail(w, "roll", &cause, None);
            return Err(cause.into());
        }

        let sealed_view = SegmentView {
            base_offset: w.segment.base_offset(),
            file: w.segment.file(),
            end: w.segment.size(),
            index: w.index.view(),
        };
        // Copy-on-write: snapshots holding the old map keep it unchanged.
        let mut sealed = BTreeMap::clone(&w.sealed);
        sealed.insert(sealed_view.base_offset, sealed_view);
        w.sealed = Arc::new(sealed);
        w.segment = segment;
        w.index = index;
        self.publish(w.snapshot());
        Ok(())
    }

    /// fsyncs the active segment's data (`sync_data`, D8).
    fn sync_segment(&self, w: &Writer) -> io::Result<()> {
        #[cfg(test)]
        self.faults.check_sync()?;
        w.segment.sync()
    }

    /// Undoes an unpublished append: index entries and segment bytes since
    /// the marks. The in-memory state is always restored; the result says
    /// whether the files were truncated too.
    fn rollback(&self, w: &mut Writer, segment_mark: u64, index_mark: IndexMark) -> io::Result<()> {
        let index = w.index.rollback(index_mark);
        let segment = w.segment.truncate(segment_mark);
        #[cfg(test)]
        self.faults.check_truncate()?;
        segment.and(index)
    }

    /// Marks the log failed after a failed fsync during `during` (D8) and
    /// logs it at error level. `rollback` is the rollback's result, if the
    /// failure needed one.
    fn fail(
        &self,
        w: &mut Writer,
        during: &str,
        cause: &io::Error,
        rollback: Option<io::Result<()>>,
    ) {
        let (topic, partition) = (self.topic.as_str(), self.partition);
        match rollback {
            Some(Err(rollback_error)) => tracing::error!(
                topic, partition, error = %cause, %rollback_error,
                "fsync failed during {during} and the rollback failed too; \
                 partition log failed, appends refused until the broker restarts"
            ),
            _ => tracing::error!(
                topic, partition, error = %cause,
                "fsync failed during {during}; nothing published; \
                 partition log failed, appends refused until the broker restarts"
            ),
        }
        w.failed = Some(format!("fsync failed during {during}: {cause}"));
    }

    /// The current published snapshot.
    fn snapshot(&self) -> Arc<LogEnd> {
        // A poisoned lock still holds a complete snapshot: the only write is
        // one `Arc` assignment, which cannot be left half done.
        let end = self.end.read().unwrap_or_else(|e| e.into_inner());
        Arc::clone(&end)
    }

    /// Replaces the published snapshot. Called with the writer lock held.
    fn publish(&self, end: LogEnd) {
        let mut slot = self.end.write().unwrap_or_else(|e| e.into_inner());
        *slot = Arc::new(end);
    }

    fn lock_writer(&self) -> Result<MutexGuard<'_, Writer>> {
        // A panic mid-append could leave segment and index out of step, so a
        // poisoned writer refuses further appends instead of guessing.
        self.writer.lock().map_err(|_| {
            StorageError::Io(io::Error::other("log writer poisoned by an earlier panic"))
        })
    }
}

/// The size-based roll rule (§6): roll when the next set would push the
/// active segment past `segment_bytes`. An empty segment never rolls, so a set
/// bigger than `segment_bytes` gets a segment of its own instead of looping;
/// a set is never split across segments.
fn needs_roll(segment_size: u64, set_len: u64, segment_bytes: u64) -> bool {
    segment_size > 0 && segment_size + set_len > segment_bytes
}

/// **M0 open question 5** (one shared `max_message_bytes`): the size limit
/// for one message, header included. Only this function and the config
/// default change with the decision.
fn check_message_size(len: u64, max: u64) -> Result<()> {
    if len > max {
        return Err(StorageError::MessageTooLarge { size: len, max });
    }
    Ok(())
}

/// **M0 open question 3** (KIP-74): how many bytes a read returns.
///
/// `max_bytes`, capped at what the segment has (`available`). With
/// `min_one_message`, a first message bigger than `max_bytes` is returned
/// whole (still capped at `available`), so a consumer always makes progress.
fn read_len(max_bytes: u32, first_len: u64, available: u64, min_one_message: bool) -> u32 {
    let mut len = u64::from(max_bytes).min(available);
    if min_one_message && len < first_len {
        len = first_len.min(available);
    }
    // first_len <= max_message_bytes <= u32::MAX (config validation), so this
    // cannot saturate; saturating keeps it panic-free regardless.
    u32::try_from(len).unwrap_or(u32::MAX)
}

/// Finds where the message with `offset` starts in `seg` and its length:
/// index lookup, then read 12-byte headers forward (§5).
fn find_message(seg: &SegmentView, offset: i64) -> Result<(u64, u64)> {
    let (_, mut position) = seg.index.lookup(offset);
    let mut header = [0; LOG_OVERHEAD];
    while position + LOG_OVERHEAD as u64 <= seg.end {
        seg.file.read_exact_at(&mut header, position)?;
        let (found, size) =
            read_header(&header).ok_or_else(|| corrupt_log("short header".into()))?;
        let size = u64::try_from(size)
            .map_err(|_| corrupt_log(format!("negative size at position {position}")))?;
        let len = LOG_OVERHEAD as u64 + size;
        if found == offset {
            return Ok((position, len));
        }
        if found > offset {
            break;
        }
        position += len;
    }
    Err(corrupt_log(format!(
        "offset {offset} not found in segment {}",
        seg.base_offset
    )))
}

/// fsyncs a directory, so entries created in it (files, subdirectories)
/// survive a crash (D8).
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// The directory holding `dir`; `.` for a bare relative name.
fn parent_dir(dir: &Path) -> &Path {
    match dir.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// Reads the `offset` and `size` fields at the start of `bytes`. `None` if
/// fewer than [`LOG_OVERHEAD`] bytes are given.
fn read_header(bytes: &[u8]) -> Option<(i64, i32)> {
    let offset = i64::from_be_bytes(bytes.get(..8)?.try_into().ok()?);
    let size = i32::from_be_bytes(bytes.get(8..LOG_OVERHEAD)?.try_into().ok()?);
    Some((offset, size))
}

fn corrupt_log(msg: String) -> StorageError {
    StorageError::Io(io::Error::new(io::ErrorKind::InvalidData, msg))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{break_crc, encode_message, message_set, set_magic};
    use mk_protocol::{DecodeError, decode_message_set};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    fn new_log(dir: &Path, config: LogConfig) -> Log {
        Log::create(dir, config).unwrap()
    }

    /// Dense index (one entry per ~2 test messages) so lookups are exercised.
    fn small_config() -> LogConfig {
        LogConfig {
            segment_bytes: 1024 * 1024,
            index_interval_bytes: 64,
            ..Default::default()
        }
    }

    /// Decodes whole messages from a read with the client's decoder (CRC
    /// and magic checked): (offset, value). Drops a partial tail.
    fn decode(bytes: &[u8]) -> Vec<(i64, Vec<u8>)> {
        decode_message_set(Bytes::copy_from_slice(bytes))
            .unwrap()
            .into_iter()
            .map(|m| (m.offset, m.value.unwrap().to_vec()))
            .collect()
    }

    fn read_all(log: &Log, offset: i64) -> Vec<(i64, Vec<u8>)> {
        decode(&log.read(offset, u32::MAX).unwrap().read_bytes().unwrap())
    }

    #[test]
    fn new_log_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(&dir.path().join("chat-0"), LogConfig::default());
        assert_eq!(log.high_watermark(), 0);
        assert_eq!(log.log_start_offset(), 0);
        let slice = log.read(0, 100).unwrap();
        assert_eq!((slice.position, slice.len, slice.high_watermark), (0, 0, 0));
        assert!(log.dir().join("00000000000000000000.log").exists());
        assert!(log.dir().join("00000000000000000000.index").exists());
        assert_eq!(log.config(), &LogConfig::default());
    }

    #[test]
    fn create_refuses_existing_segments() {
        let dir = tempfile::tempdir().unwrap();
        drop(new_log(dir.path(), LogConfig::default()));
        let err = Log::create(dir.path(), LogConfig::default()).unwrap_err();
        assert!(
            matches!(err, StorageError::RecoveryNotSupported(_)),
            "{err}"
        );
    }

    #[test]
    fn create_rejects_invalid_config() {
        let dir = tempfile::tempdir().unwrap();
        let config = LogConfig {
            index_interval_bytes: 0,
            ..Default::default()
        };
        let err = Log::create(dir.path(), config).unwrap_err();
        assert!(matches!(err, StorageError::InvalidConfig(_)));
    }

    #[test]
    fn append_assigns_consecutive_offsets() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        let info = log.append(&mut message_set(&[b"a", b"b", b"c"])).unwrap();
        assert_eq!(
            info,
            AppendInfo {
                base_offset: 0,
                last_offset: 2,
                count: 3
            }
        );
        let info = log.append(&mut message_set(&[b"d"])).unwrap();
        assert_eq!((info.base_offset, info.last_offset), (3, 3));
        assert_eq!(log.high_watermark(), 4);
    }

    #[test]
    fn empty_set_appends_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        log.append(&mut message_set(&[b"a"])).unwrap();
        let info = log.append(&mut []).unwrap();
        assert_eq!((info.base_offset, info.last_offset, info.count), (1, 0, 0));
        assert_eq!(log.high_watermark(), 1);
    }

    #[test]
    fn read_returns_stored_wire_bytes_from_any_offset() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        let mut set = message_set(&[b"zero", b"one", b"two"]);
        log.append(&mut set).unwrap();

        // Stored format = wire format (§4): the read is exactly the stamped set.
        let slice = log.read(0, u32::MAX).unwrap();
        assert_eq!(slice.read_bytes().unwrap(), set);
        assert_eq!(slice.high_watermark, 3);

        let got = read_all(&log, 1);
        assert_eq!(got, [(1, b"one".to_vec()), (2, b"two".to_vec())]);
    }

    #[test]
    fn read_through_index_finds_every_offset() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), small_config());
        for i in 0..300u32 {
            log.append(&mut message_set(&[&i.to_be_bytes()])).unwrap();
        }
        let index_len = log.lock_writer().unwrap().index.len();
        assert!(index_len > 50, "index should be in use, has {index_len}");
        for offset in 0..300 {
            let got = read_all(&log, offset);
            assert_eq!(got[0], (offset, (offset as u32).to_be_bytes().to_vec()));
            assert_eq!(got.len(), 300 - offset as usize);
        }
    }

    #[test]
    fn max_bytes_cut_leaves_a_partial_tail() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        log.append(&mut message_set(&[b"aaaa", b"bbbb"])).unwrap();
        let one = encode_message(None, Some(b"aaaa")).len() as u32;
        let slice = log.read(0, one + 5).unwrap();
        assert_eq!(slice.len, one + 5);
        assert_eq!(decode(&slice.read_bytes().unwrap()).len(), 1);
    }

    #[test]
    fn first_message_bigger_than_max_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let big = vec![7; 500];
        let one = encode_message(None, Some(&big)).len() as u32;

        let log = new_log(&dir.path().join("kip74"), LogConfig::default());
        log.append(&mut message_set(&[&big, b"next"])).unwrap();
        let slice = log.read(0, 10).unwrap();
        assert_eq!(slice.len, one); // whole first message, not the second
        assert_eq!(decode(&slice.read_bytes().unwrap()).len(), 1);

        let config = LogConfig {
            min_one_message: false,
            ..Default::default()
        };
        let log = new_log(&dir.path().join("cut"), config);
        log.append(&mut message_set(&[&big])).unwrap();
        assert_eq!(log.read(0, 10).unwrap().len, 10);
    }

    #[test]
    fn read_out_of_range() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        log.append(&mut message_set(&[b"a"])).unwrap();
        for offset in [-1, 2, i64::MAX] {
            let err = log.read(offset, 100).unwrap_err();
            assert!(
                matches!(
                    err,
                    StorageError::OffsetOutOfRange {
                        start: 0,
                        end: 1,
                        ..
                    }
                ),
                "{offset}: {err}"
            );
            assert_eq!(err.error_code(), 1);
        }
        assert_eq!(log.read(1, 100).unwrap().len, 0); // == high watermark
    }

    /// Appends `bad` after one good message and checks the whole set is
    /// rejected with `expected`, nothing written, `bad` itself untouched.
    fn assert_rejected(mut bad: Vec<u8>, expected: DecodeError) {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        let mut rx = log.subscribe();
        log.append(&mut message_set(&[b"ok"])).unwrap();
        rx.borrow_and_update();
        let before = bad.clone();

        let err = log.append(&mut bad).unwrap_err();
        assert!(
            matches!(&err, StorageError::CorruptMessage(e) if *e == expected),
            "{err}"
        );
        assert_eq!(err.error_code(), 2);
        assert_eq!(bad, before, "offsets were stamped into a rejected set");
        assert_eq!(log.high_watermark(), 1);
        assert_eq!(
            log.lock_writer().unwrap().segment.size(),
            encode_message(None, Some(b"ok")).len() as u64
        );
        assert!(!rx.has_changed().unwrap());
        assert_eq!(read_all(&log, 0), [(0, b"ok".to_vec())]);
    }

    #[test]
    fn bad_crc_rejects_the_whole_set() {
        let mut bad = message_set(&[b"x", b"y"]);
        break_crc(&mut bad); // second message
        let last = encode_message(None, Some(b"y"));
        // stored CRC unchanged, computed over the flipped value
        let stored = u32::from_be_bytes(last[12..16].try_into().unwrap());
        let mut flipped = last[16..].to_vec();
        *flipped.last_mut().unwrap() ^= 1;
        let computed = crc32fast::hash(&flipped);
        assert_rejected(bad, DecodeError::CrcMismatch { stored, computed });
    }

    #[test]
    fn wrong_magic_rejects_the_whole_set() {
        let mut bad = message_set(&[b"x", b"y"]);
        let second = encode_message(None, Some(b"x")).len();
        set_magic(&mut bad, second, 0); // Kafka's v0 layout: not ours (D2)
        assert_rejected(bad, DecodeError::UnsupportedMagic(0));
    }

    #[test]
    fn partial_tail_rejects_the_whole_set() {
        let mut bad = message_set(&[b"x", b"y"]);
        bad.truncate(bad.len() - 3);
        let left = encode_message(None, Some(b"y")).len() - 3;
        assert_rejected(bad, DecodeError::PartialMessage { len: left });
    }

    #[test]
    fn stored_messages_are_magic_1_with_stamped_offsets() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        log.append(&mut message_set(&[b"a"])).unwrap();
        log.append(&mut message_set(&[b"b", b"c"])).unwrap();
        let bytes = log.read(0, u32::MAX).unwrap().read_bytes().unwrap();
        let messages = decode_message_set(bytes.clone()).unwrap();
        let offsets: Vec<i64> = messages.iter().map(|m| m.offset).collect();
        assert_eq!(offsets, [0, 1, 2]);
        assert_eq!(bytes[LOG_OVERHEAD + 4], mk_protocol::message::MAGIC);
    }

    #[test]
    fn too_large_message_is_rejected_and_nothing_written() {
        let dir = tempfile::tempdir().unwrap();
        let config = LogConfig {
            max_message_bytes: 100,
            ..Default::default()
        };
        let log = new_log(dir.path(), config);
        let err = log
            .append(&mut message_set(&[b"small", &[0; 200]]))
            .unwrap_err();
        assert!(matches!(
            err,
            StorageError::MessageTooLarge { max: 100, .. }
        ));
        assert_eq!(log.high_watermark(), 0);
        assert_eq!(log.lock_writer().unwrap().segment.size(), 0);
    }

    #[test]
    fn read_len_rules() {
        // plain cap at max_bytes, and at what is available
        assert_eq!(read_len(100, 40, 1000, true), 100);
        assert_eq!(read_len(100, 40, 60, true), 60);
        // first message bigger than max_bytes
        assert_eq!(read_len(10, 40, 1000, true), 40);
        assert_eq!(read_len(10, 40, 1000, false), 10);
    }

    /// The capacity bound: a segment that stays within `segment_bytes` never
    /// fills its index buffer, whatever the message sizes.
    #[test]
    fn index_capacity_holds_for_any_message_size_within_segment_bytes() {
        let dir = tempfile::tempdir().unwrap();
        for (segment_bytes, interval) in [(1000, 100), (1000, 7), (4096, 4096), (999, 1000)] {
            let config = LogConfig {
                segment_bytes,
                index_interval_bytes: interval,
                ..Default::default()
            };
            for msg_len in 1..=(3 * interval).min(segment_bytes) {
                let sub = dir
                    .path()
                    .join(format!("{segment_bytes}-{interval}-{msg_len}"));
                fs::create_dir(&sub).unwrap();
                let mut index =
                    OffsetIndex::create(&sub, 0, interval, config.index_capacity()).unwrap();
                let mut position = 0;
                let mut offset = 0;
                while position + msg_len <= segment_bytes {
                    index.on_append(offset, position, msg_len).unwrap();
                    position += msg_len;
                    offset += 1;
                }
                assert!(
                    index.len() < index.capacity(),
                    "S={segment_bytes} I={interval} m={msg_len}: {} of {}",
                    index.len(),
                    index.capacity()
                );
            }
        }
    }

    /// Readers racing the writer always see a consistent snapshot: the slice
    /// ends exactly on a message boundary, starts at the requested offset,
    /// and holds only offsets below its high watermark.
    #[test]
    fn concurrent_readers_see_consistent_snapshots() {
        check_concurrent_reads(small_config(), true);
    }

    /// Same, with a roll every ~100 messages: reads in sealed segments stop
    /// at the segment end, and no reader ever sees a half-done roll.
    #[test]
    fn concurrent_readers_see_consistent_snapshots_across_rolls() {
        let config = LogConfig {
            segment_bytes: 4096,
            ..small_config()
        };
        check_concurrent_reads(config, false);
    }

    /// With `single_segment`, every read must reach the high watermark;
    /// otherwise it may stop earlier, at the end of its segment.
    fn check_concurrent_reads(config: LogConfig, single_segment: bool) {
        const MESSAGES: u32 = 2000;
        let dir = tempfile::tempdir().unwrap();
        let log = Arc::new(new_log(dir.path(), config));
        let done = Arc::new(AtomicBool::new(false));

        let readers: Vec<_> = (0..4)
            .map(|_| {
                let log = Arc::clone(&log);
                let done = Arc::clone(&done);
                thread::spawn(move || {
                    let mut checks = 0;
                    while !done.load(Ordering::Acquire) {
                        let hwm = log.high_watermark();
                        if hwm == 0 {
                            continue; // nothing appended yet: reads are empty
                        }
                        for target in [0, hwm / 2, hwm - 1] {
                            let slice = log.read(target, u32::MAX).unwrap();
                            let bytes = slice.read_bytes().unwrap();
                            let got = decode(&bytes);
                            let whole: usize =
                                got.iter().map(|(_, v)| LOG_OVERHEAD + 22 + v.len()).sum();
                            assert_eq!(whole, bytes.len(), "slice ends mid-message");
                            assert_eq!(got[0].0, target);
                            for (i, (offset, value)) in got.iter().enumerate() {
                                assert_eq!(*offset, target + i as i64);
                                assert_eq!(value, &(*offset as u32).to_be_bytes());
                            }
                            let last = got.last().unwrap().0;
                            if single_segment {
                                assert_eq!(last, slice.high_watermark - 1);
                            } else {
                                assert!(last < slice.high_watermark);
                            }
                            checks += 1;
                        }
                    }
                    checks
                })
            })
            .collect();

        for i in 0..MESSAGES {
            log.append(&mut message_set(&[&i.to_be_bytes()])).unwrap();
        }
        done.store(true, Ordering::Release);
        let checks: usize = readers.into_iter().map(|r| r.join().unwrap()).sum();
        assert!(checks > 0);
        assert_eq!(log.high_watermark(), i64::from(MESSAGES));
        let sealed = log.lock_writer().unwrap().sealed.len();
        assert_eq!(sealed == 0, single_segment, "{sealed} sealed segments");
    }

    // ---- segment roll (step 4) ----

    /// Size of one test message with a 4-byte value.
    fn msg4() -> u64 {
        encode_message(None, Some(&[0; 4])).len() as u64
    }

    /// Room for exactly three 4-byte-value messages per segment.
    fn three_per_segment() -> LogConfig {
        LogConfig {
            segment_bytes: 3 * msg4(),
            index_interval_bytes: 16,
            ..Default::default()
        }
    }

    fn append_n(log: &Log, from: u32, n: u32) {
        for i in from..from + n {
            log.append(&mut message_set(&[&i.to_be_bytes()])).unwrap();
        }
    }

    fn segment_bases(log: &Log) -> Vec<i64> {
        let w = log.lock_writer().unwrap();
        let mut bases: Vec<i64> = w.sealed.keys().copied().collect();
        bases.push(w.segment.base_offset());
        bases
    }

    #[test]
    fn needs_roll_rule() {
        assert!(!needs_roll(0, 500, 100)); // empty segment never rolls
        assert!(!needs_roll(60, 40, 100)); // exact fit stays
        assert!(needs_roll(60, 41, 100));
        assert!(needs_roll(100, 1, 100));
    }

    #[test]
    fn rolls_when_the_next_set_would_not_fit() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), three_per_segment());
        append_n(&log, 0, 7);
        assert_eq!(segment_bases(&log), [0, 3, 6]);
        for base in [0, 3, 6] {
            let name = segment::file_name(base, LOG_EXTENSION);
            assert!(dir.path().join(&name).exists(), "{name}");
        }
        // Full segments are exactly segment_bytes: the exact fit did not roll.
        let full = 3 * msg4();
        for base in [0, 3] {
            let path = dir.path().join(segment::file_name(base, LOG_EXTENSION));
            assert_eq!(fs::metadata(path).unwrap().len(), full);
        }
        assert_eq!(log.high_watermark(), 7);
    }

    #[test]
    fn reads_stop_at_the_segment_end() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), three_per_segment());
        append_n(&log, 0, 7);
        let offsets = |from| -> Vec<i64> { read_all(&log, from).iter().map(|m| m.0).collect() };
        assert_eq!(offsets(0), [0, 1, 2]);
        assert_eq!(offsets(2), [2]);
        assert_eq!(offsets(3), [3, 4, 5]);
        assert_eq!(offsets(6), [6]);
        // A consumer following "next = last + 1" walks across segments.
        let mut next = 0;
        let mut seen = Vec::new();
        while next < log.high_watermark() {
            let got = read_all(&log, next);
            seen.extend(got.iter().map(|m| m.0));
            next = got.last().unwrap().0 + 1;
        }
        assert_eq!(seen, (0..7).collect::<Vec<_>>());
    }

    #[test]
    fn set_bigger_than_a_segment_gets_a_segment_of_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), three_per_segment());
        let five: Vec<&[u8]> = vec![b"aaaa"; 5];

        // Into the empty first segment: no roll, segment 0 grows past the limit.
        log.append(&mut message_set(&five)).unwrap();
        assert_eq!(segment_bases(&log), [0]);

        // After it: roll; another oversized set: roll again, never split.
        append_n(&log, 0, 1);
        log.append(&mut message_set(&five)).unwrap();
        append_n(&log, 0, 1);
        assert_eq!(segment_bases(&log), [0, 5, 6, 11]);
        let offsets: Vec<i64> = read_all(&log, 6).iter().map(|m| m.0).collect();
        assert_eq!(offsets, [6, 7, 8, 9, 10]);
    }

    #[test]
    fn rejected_set_does_not_roll() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), three_per_segment());
        append_n(&log, 0, 3); // segment 0 is full
        let mut bad = message_set(&[b"xxxx"]);
        break_crc(&mut bad);
        assert_eq!(log.append(&mut bad).unwrap_err().error_code(), 2);
        assert_eq!(segment_bases(&log), [0]);
        assert!(
            !dir.path()
                .join(segment::file_name(3, LOG_EXTENSION))
                .exists()
        );
    }

    #[test]
    fn many_rolls_keep_every_offset_readable_and_indexes_unfilled() {
        let dir = tempfile::tempdir().unwrap();
        let config = LogConfig {
            segment_bytes: 1024,
            ..small_config()
        };
        let log = new_log(dir.path(), config.clone());
        append_n(&log, 0, 300);
        let sealed = Arc::clone(&log.lock_writer().unwrap().sealed);
        assert!(sealed.len() > 5, "only {} rolls", sealed.len());
        for seg in sealed.values() {
            assert!(seg.end <= config.segment_bytes);
            assert!(seg.index.len() > 0, "sealed index unused");
            assert!(seg.index.len() < config.index_capacity());
        }
        for offset in 0..300 {
            let got = read_all(&log, offset);
            assert_eq!(got[0], (offset, (offset as u32).to_be_bytes().to_vec()));
        }
    }

    // ---- durability (D8) ----

    fn set(flag: &AtomicBool, on: bool) {
        flag.store(on, Ordering::SeqCst);
    }

    fn assert_failed(log: &Log) {
        let err = log.append(&mut message_set(&[b"later"])).unwrap_err();
        assert!(matches!(err, StorageError::Io(_)), "{err}");
        assert_eq!(err.error_code(), -1);
        assert!(err.to_string().contains("is failed"), "{err}");
    }

    #[test]
    fn failed_fsync_rolls_back_and_fails_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(&dir.path().join("chat-3"), small_config());
        append_n(&log, 0, 4);
        let size = log.lock_writer().unwrap().segment.size();
        let index_len = log.lock_writer().unwrap().index.len();
        let mut rx = log.subscribe();
        rx.borrow_and_update();

        set(&log.faults.sync, true);
        let err = log
            .append(&mut message_set(&[b"lost", b"too"]))
            .unwrap_err();
        assert!(err.to_string().contains("injected fsync failure"), "{err}");
        assert_eq!(err.error_code(), -1);
        // Nothing published or left behind, nobody woken.
        assert_eq!(log.high_watermark(), 4);
        let w = log.lock_writer().unwrap();
        assert_eq!(w.segment.size(), size);
        assert_eq!(fs::metadata(w.segment.path()).unwrap().len(), size);
        assert_eq!(w.index.len(), index_len);
        drop(w);
        assert!(!rx.has_changed().unwrap());

        // Failed for good, even once fsync works again; reads still served.
        set(&log.faults.sync, false);
        assert_failed(&log);
        assert_eq!(log.high_watermark(), 4);
        assert_eq!(read_all(&log, 0).len(), 4);
        assert_eq!((log.topic.as_str(), log.partition), ("chat", 3));
    }

    #[test]
    fn failed_rollback_still_fails_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        append_n(&log, 0, 1);
        let size = log.lock_writer().unwrap().segment.size();
        set(&log.faults.sync, true);
        set(&log.faults.truncate, true);
        log.append(&mut message_set(&[b"lost"])).unwrap_err();
        // In memory the append is undone even though the file truncate failed.
        assert_eq!(log.lock_writer().unwrap().segment.size(), size);
        assert_eq!(log.high_watermark(), 1);
        set(&log.faults.sync, false);
        set(&log.faults.truncate, false);
        assert_failed(&log);
        assert_eq!(read_all(&log, 0).len(), 1);
    }

    #[test]
    fn failed_fsync_at_roll_fails_the_log_without_rolling() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), three_per_segment());
        append_n(&log, 0, 3); // segment 0 full: the next append rolls
        set(&log.faults.sync, true);
        log.append(&mut message_set(&[b"xxxx"])).unwrap_err();
        assert_eq!(segment_bases(&log), [0]);
        assert!(
            !dir.path()
                .join(segment::file_name(3, LOG_EXTENSION))
                .exists()
        );
        set(&log.faults.sync, false);
        assert_failed(&log);
    }

    #[test]
    fn rejected_sets_do_not_fail_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let config = LogConfig {
            max_message_bytes: 100,
            ..Default::default()
        };
        let log = new_log(dir.path(), config);
        let mut bad = message_set(&[b"x"]);
        break_crc(&mut bad);
        log.append(&mut bad).unwrap_err();
        log.append(&mut message_set(&[&[0; 200]])).unwrap_err();
        append_n(&log, 0, 2);
        assert_eq!(log.high_watermark(), 2);
    }

    #[test]
    fn sync_dir_works_on_directories_and_reports_missing_ones() {
        let dir = tempfile::tempdir().unwrap();
        sync_dir(dir.path()).unwrap();
        assert!(sync_dir(&dir.path().join("missing")).is_err());
        assert_eq!(parent_dir(Path::new("chat-0")), Path::new("."));
        assert_eq!(parent_dir(Path::new("/data/chat-0")), Path::new("/data"));
    }

    // ---- reopen (PLAN §5 stretch 2) ----

    fn reopen(dir: &Path, config: LogConfig) -> Log {
        Log::open(dir, config).unwrap()
    }

    fn offsets_from(log: &Log, from: i64) -> Vec<i64> {
        let mut next = from;
        let mut seen = Vec::new();
        while next < log.high_watermark() {
            let got = read_all(log, next);
            seen.extend(got.iter().map(|m| m.0));
            next = got.last().unwrap().0 + 1;
        }
        seen
    }

    #[test]
    fn reopen_continues_where_the_log_ended() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), small_config());
        append_n(&log, 0, 10);
        drop(log);

        let log = reopen(dir.path(), small_config());
        assert_eq!((log.log_start_offset(), log.high_watermark()), (0, 10));
        assert_eq!(*log.subscribe().borrow(), 10);
        assert_eq!(read_all(&log, 3)[0], (3, 3u32.to_be_bytes().to_vec()));
        let info = log.append(&mut message_set(&[b"after"])).unwrap();
        assert_eq!(info.base_offset, 10);
        drop(log);

        // Reopen again: the append after the first reopen is there too.
        let log = reopen(dir.path(), small_config());
        assert_eq!(log.high_watermark(), 11);
        assert_eq!(read_all(&log, 10), [(10, b"after".to_vec())]);
    }

    #[test]
    fn reopen_keeps_sealed_segments_and_rolls_on() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), three_per_segment());
        append_n(&log, 0, 7);
        drop(log);

        let log = reopen(dir.path(), three_per_segment());
        assert_eq!(segment_bases(&log), [0, 3, 6]);
        assert_eq!(log.high_watermark(), 7);
        assert_eq!(offsets_from(&log, 0), (0..7).collect::<Vec<_>>());
        // Every offset is readable directly (sealed indexes loaded).
        for offset in 0..7 {
            assert_eq!(read_all(&log, offset)[0].0, offset);
        }
        // Appends continue and roll as before.
        append_n(&log, 7, 3);
        assert_eq!(segment_bases(&log), [0, 3, 6, 9]);
        assert_eq!(offsets_from(&log, 0), (0..10).collect::<Vec<_>>());
    }

    #[test]
    fn reopen_truncates_a_torn_tail_in_the_active_segment() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), three_per_segment());
        append_n(&log, 0, 5); // segments 0 (0..3) and 3 (3, 4)
        drop(log);
        let active = dir.path().join(segment::file_name(3, LOG_EXTENSION));
        let len = fs::metadata(&active).unwrap().len();
        fs::OpenOptions::new()
            .write(true)
            .open(&active)
            .unwrap()
            .set_len(len - 3)
            .unwrap();

        let log = reopen(dir.path(), three_per_segment());
        assert_eq!(log.high_watermark(), 4); // offset 4 was torn
        assert_eq!(offsets_from(&log, 0), [0, 1, 2, 3]);
        // The next append takes the torn message's offset.
        assert_eq!(
            log.append(&mut message_set(&[b"xxxx"]))
                .unwrap()
                .base_offset,
            4
        );
    }

    #[test]
    fn reopen_refuses_corruption_in_the_active_segment() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), small_config());
        append_n(&log, 0, 5);
        drop(log);
        let active = dir.path().join(segment::file_name(0, LOG_EXTENSION));
        let mut bytes = fs::read(&active).unwrap();
        bytes[msg4() as usize - 1] ^= 1; // CRC of offset 0
        fs::write(&active, &bytes).unwrap();
        let err = Log::open(dir.path(), small_config()).unwrap_err();
        assert!(err.to_string().contains("corrupt before its tail"), "{err}");
        assert_eq!(fs::read(&active).unwrap(), bytes); // left as it was
    }

    #[test]
    fn reopen_after_a_crash_inside_a_roll() {
        // The old segment was sealed (fsynced) and the new .log created, but
        // the crash came before its .index.
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), three_per_segment());
        append_n(&log, 0, 3);
        drop(log);
        Segment::create(dir.path(), 3).unwrap();
        let log = reopen(dir.path(), three_per_segment());
        assert_eq!(segment_bases(&log), [0, 3]);
        assert_eq!(log.high_watermark(), 3);
        assert!(
            dir.path()
                .join(segment::file_name(3, INDEX_EXTENSION))
                .exists()
        );
        append_n(&log, 3, 1);
        assert_eq!(offsets_from(&log, 0), [0, 1, 2, 3]);
    }

    #[test]
    fn reopen_deletes_orphan_index_files() {
        let dir = tempfile::tempdir().unwrap();
        drop(new_log(dir.path(), small_config()));
        let orphan = dir.path().join(segment::file_name(99, INDEX_EXTENSION));
        fs::write(&orphan, [0; 8]).unwrap();
        fs::write(dir.path().join("notes.txt"), b"not ours").unwrap();
        let log = reopen(dir.path(), small_config());
        assert!(!orphan.exists());
        assert!(dir.path().join("notes.txt").exists()); // other files left alone
        assert_eq!(log.high_watermark(), 0);
    }

    #[test]
    fn reopen_of_a_dir_without_segments_starts_fresh() {
        // A crash inside `create` after the directory, before the segment.
        let dir = tempfile::tempdir().unwrap();
        let log = reopen(dir.path(), small_config());
        assert_eq!((log.log_start_offset(), log.high_watermark()), (0, 0));
        append_n(&log, 0, 2);
        assert_eq!(log.high_watermark(), 2);
    }

    #[test]
    fn reopen_fails_on_a_broken_sealed_segment() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), three_per_segment());
        append_n(&log, 0, 7);
        drop(log);
        // Sealed indexes are trusted, not rebuilt: a missing one fails.
        let index = dir.path().join(segment::file_name(3, INDEX_EXTENSION));
        fs::remove_file(&index).unwrap();
        let err = Log::open(dir.path(), three_per_segment()).unwrap_err();
        assert!(
            matches!(&err, StorageError::Io(e) if e.kind() == io::ErrorKind::NotFound),
            "{err}"
        );

        // An index reaching into the next segment fails too.
        fs::write(&index, [0, 0, 0, 9, 0, 0, 0, 1]).unwrap(); // relative 9 at position 1
        let err = Log::open(dir.path(), three_per_segment()).unwrap_err();
        assert!(err.to_string().contains("past the next segment"), "{err}");
    }

    #[test]
    fn reopen_rejects_an_invalid_config() {
        let dir = tempfile::tempdir().unwrap();
        drop(new_log(dir.path(), small_config()));
        let config = LogConfig {
            index_interval_bytes: 0,
            ..Default::default()
        };
        assert!(matches!(
            Log::open(dir.path(), config),
            Err(StorageError::InvalidConfig(_))
        ));
    }

    // ---- new-data notifier (§10) ----

    #[test]
    fn subscribe_starts_at_the_high_watermark_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        append_n(&log, 0, 2);
        let rx = log.subscribe();
        assert_eq!(*rx.borrow(), 2);
        assert!(!rx.has_changed().unwrap());
    }

    #[test]
    fn append_notifies_with_the_new_high_watermark() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        let mut rx = log.subscribe();
        log.append(&mut message_set(&[b"a", b"b"])).unwrap();
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), 2);
        assert!(!rx.has_changed().unwrap());
    }

    #[test]
    fn several_appends_coalesce_into_the_latest_value() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        let mut rx = log.subscribe();
        append_n(&log, 0, 5);
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), 5);
        assert!(!rx.has_changed().unwrap());
    }

    #[test]
    fn empty_rejected_and_roll_only_changes_do_not_notify() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), three_per_segment());
        append_n(&log, 0, 3); // segment 0 full
        let mut rx = log.subscribe();

        log.append(&mut []).unwrap();
        let mut bad = message_set(&[b"xxxx"]);
        break_crc(&mut bad);
        log.append(&mut bad).unwrap_err();
        assert!(!rx.has_changed().unwrap());

        // The next append rolls and then writes: exactly one change, value 4.
        append_n(&log, 3, 1);
        assert_eq!(segment_bases(&log), [0, 3]);
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), 4);
    }

    #[test]
    fn notified_reader_finds_the_new_messages() {
        let dir = tempfile::tempdir().unwrap();
        let log = Arc::new(new_log(dir.path(), small_config()));
        let mut rx = log.subscribe();
        let writer = {
            let log = Arc::clone(&log);
            thread::spawn(move || append_n(&log, 0, 500))
        };
        // Follow the log like a long-polling consumer: wait, read, repeat.
        let mut next = 0;
        while next < 500 {
            let hwm = *rx.borrow_and_update();
            while next < hwm {
                let got = read_all(&log, next);
                assert!(!got.is_empty(), "notified up to {hwm} but {next} is empty");
                next = got.last().unwrap().0 + 1;
            }
            if next < 500 {
                // Blocking wait without a runtime.
                tokio_block_on(rx.changed()).unwrap();
            }
        }
        writer.join().unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn long_poll_wakes_on_append_and_times_out_without_one() {
        use std::time::Duration;
        use tokio::time::timeout;

        let dir = tempfile::tempdir().unwrap();
        let log = Arc::new(new_log(dir.path(), LogConfig::default()));
        let mut rx = log.subscribe();

        // Nothing appended: the wait times out (like max_wait_ms expiring).
        let waited = timeout(Duration::from_millis(20), rx.changed()).await;
        assert!(waited.is_err());

        let writer = {
            let log = Arc::clone(&log);
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(20));
                log.append(&mut message_set(&[b"hi"])).unwrap();
            })
        };
        timeout(Duration::from_secs(5), rx.changed())
            .await
            .expect("not woken by append")
            .unwrap();
        assert_eq!(*rx.borrow(), 1);
        assert_eq!(read_all(&log, 0), [(0, b"hi".to_vec())]);
        writer.join().unwrap();
    }

    #[test]
    fn dropping_the_log_ends_waits() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        let mut rx = log.subscribe();
        drop(log);
        assert!(tokio_block_on(rx.changed()).is_err());
    }

    /// Runs a future to completion on a throwaway current-thread runtime.
    fn tokio_block_on<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(f)
    }
}
