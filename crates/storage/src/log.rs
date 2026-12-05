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

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use bytes::Bytes;

use crate::config::LogConfig;
use crate::error::{Result, StorageError};
use crate::index::{IndexView, OffsetIndex};
use crate::segment::{self, LOG_EXTENSION, Segment};
use crate::stamp::{LOG_OVERHEAD, OffsetStamper, read_header};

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
    config: LogConfig,
    stamper: Arc<dyn OffsetStamper>,
    writer: Mutex<Writer>,
    end: RwLock<Arc<LogEnd>>,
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
    /// `stamper` validates produced sets and writes offsets into them (§4;
    /// temporary seam, see [`OffsetStamper`]).
    ///
    /// Fails with `RecoveryNotSupported` if `dir` already holds segments:
    /// reopening a log needs crash recovery (§9, milestone M3).
    pub fn create(dir: &Path, config: LogConfig, stamper: Arc<dyn OffsetStamper>) -> Result<Log> {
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
            OffsetIndex::create(dir, 0, config.index_interval_bytes, config.index_capacity())?;
        let writer = Writer {
            segment,
            index,
            next_offset: 0,
            log_start_offset: 0,
            sealed: Arc::new(BTreeMap::new()),
        };
        let end = Arc::new(writer.snapshot());
        Ok(Log {
            dir: dir.to_path_buf(),
            config,
            stamper,
            writer: Mutex::new(writer),
            end: RwLock::new(end),
        })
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
    /// Validates and stamps offsets through the stamper, rejects any message
    /// above `max_message_bytes`, writes the set to the active segment,
    /// updates the index and publishes the new end. Readers see the messages
    /// as soon as this returns (§6; no fsync, see open question 1).
    ///
    /// On any error nothing is published and the segment and index are
    /// rolled back, so the log is as before.
    pub fn append(&self, message_set: &mut [u8]) -> Result<AppendInfo> {
        let mut guard = self.lock_writer()?;
        let w = &mut *guard;
        let base_offset = w.next_offset;
        let count = self
            .stamper
            .stamp(message_set, base_offset)
            .map_err(StorageError::CorruptMessage)?;
        if count == 0 {
            return Ok(AppendInfo {
                base_offset,
                last_offset: base_offset - 1,
                count: 0,
            });
        }
        let bounds = message_bounds(message_set, base_offset, count)?;
        for &(_, len) in &bounds {
            check_message_size(len, self.config.max_message_bytes)?;
        }

        let segment_mark = w.segment.size();
        let index_mark = w.index.mark();
        let position = w.segment.append(message_set)?;
        for (offset, &(start, len)) in (base_offset..).zip(&bounds) {
            if let Err(err) = w.index.on_append(offset, position + start, len) {
                w.index.rollback(index_mark);
                w.segment.truncate(segment_mark);
                return Err(err.into());
            }
        }
        w.next_offset = base_offset + count as i64;
        self.publish(w.snapshot());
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

/// Start (within the set) and length of each message of a stamped set, and
/// a check that the offsets are the ones just stamped.
fn message_bounds(set: &[u8], base_offset: i64, count: usize) -> Result<Vec<(u64, u64)>> {
    let mut bounds = Vec::with_capacity(count);
    let mut pos = 0usize;
    for expected in (base_offset..).take(count) {
        let (offset, size) = set
            .get(pos..)
            .and_then(read_header)
            .ok_or_else(|| stamper_bug("message header past the end of the set"))?;
        let size = usize::try_from(size).map_err(|_| stamper_bug("negative size"))?;
        if offset != expected {
            return Err(stamper_bug("offsets not stamped consecutively"));
        }
        let len = LOG_OVERHEAD + size;
        bounds.push((pos as u64, len as u64));
        pos += len;
    }
    if pos != set.len() {
        return Err(stamper_bug("message count does not cover the whole set"));
    }
    Ok(bounds)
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

fn stamper_bug(msg: &str) -> StorageError {
    StorageError::CorruptMessage(format!("offset stamper broke its contract: {msg}").into())
}

fn corrupt_log(msg: String) -> StorageError {
    StorageError::Io(io::Error::new(io::ErrorKind::InvalidData, msg))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stamp::testing::{FakeStamper, encode_message, message_set};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    fn new_log(dir: &Path, config: LogConfig) -> Log {
        Log::create(dir, config, Arc::new(FakeStamper)).unwrap()
    }

    /// Dense index (one entry per ~2 test messages) so lookups are exercised.
    fn small_config() -> LogConfig {
        LogConfig {
            segment_bytes: 1024 * 1024,
            index_interval_bytes: 64,
            ..Default::default()
        }
    }

    /// Decodes whole messages from a read: (offset, value). Stops at a
    /// partial tail, like a client does.
    fn decode(bytes: &[u8]) -> Vec<(i64, Vec<u8>)> {
        let mut out = Vec::new();
        let mut pos = 0;
        while let Some((offset, size)) = bytes.get(pos..).and_then(read_header) {
            let end = pos + LOG_OVERHEAD + size as usize;
            let Some(msg) = bytes.get(pos..end) else {
                break;
            };
            // value length at 30..34, value from 34 (key is null in tests).
            let vlen = i32::from_be_bytes(msg[30..34].try_into().unwrap()) as usize;
            out.push((offset, msg[34..34 + vlen].to_vec()));
            pos = end;
        }
        out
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
        let err = Log::create(dir.path(), LogConfig::default(), Arc::new(FakeStamper)).unwrap_err();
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
        let err = Log::create(dir.path(), config, Arc::new(FakeStamper)).unwrap_err();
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

    #[test]
    fn corrupt_set_is_rejected_and_log_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let log = new_log(dir.path(), LogConfig::default());
        log.append(&mut message_set(&[b"ok"])).unwrap();
        let mut bad = message_set(&[b"x", b"y"]);
        let last = bad.len() - 1;
        bad[last] ^= 1;
        let err = log.append(&mut bad).unwrap_err();
        assert_eq!(err.error_code(), 2);
        assert_eq!(log.high_watermark(), 1);
        assert_eq!(log.lock_writer().unwrap().segment.size(), {
            encode_message(None, Some(b"ok")).len() as u64
        });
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
        const MESSAGES: u32 = 2000;
        let dir = tempfile::tempdir().unwrap();
        let log = Arc::new(new_log(dir.path(), small_config()));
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
                            assert_eq!(got.last().unwrap().0, slice.high_watermark - 1);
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
    }
}
