//! Recovery of a log's active (last) segment at reopen (storage contract §9,
//! PLAN §5 stretch 2).
//!
//! D8 acks a Produce only after its set is fsynced, so a crash can damage
//! only the one append that was in flight, at the very end of the active
//! segment. Sealed segments were fsynced at roll and are trusted (not here).
//!
//! [`recover_active`] reads the **whole** active segment and checks every
//! message: `size` in range, body complete, CRC / magic / attributes (with
//! `mk_protocol::assign_offsets`), and `offset` = previous + 1. The `.index`
//! is not fsynced per append (D8), so it is never trusted: it is rebuilt
//! from the scan.
//!
//! # What is a torn tail (owner decision 2026-12-08, rule "a+")
//!
//! At the first message that fails a check, the rest of the file is a torn
//! tail, and is truncated away, only if:
//! - the message is **incomplete**: fewer than 12 header bytes are left, or
//!   its `12 + size` runs past the end of the file (an interrupted write
//!   leaves a prefix, so every process crash ends like this); or
//! - **everything from there to the end is zero bytes** (an OS crash can
//!   leave an extended file region unwritten; a real message is never all
//!   zeros, since `size = 0` is invalid).
//!
//! Anything else (a complete message with a bad CRC, size or offset that is
//! not followed only by zeros) is corruption of data that may have been
//! acked: recovery fails, and the caller fails only that partition. Never
//! silently drop what may have been acked.
//!
//! A complete, valid message that was written but not yet fsynced when the
//! process died passes the checks and survives, although it was never acked:
//! a retrying producer can then store it twice (at-least-once, P3).

use std::fs;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;

use mk_protocol::assign_offsets;
use mk_protocol::message::{LOG_OVERHEAD, MIN_MESSAGE_SIZE};

use crate::config::LogConfig;
use crate::error::{Result, StorageError};
use crate::index::OffsetIndex;
use crate::segment::{INDEX_EXTENSION, Segment, file_name};

/// The active segment after recovery, ready for appends.
#[derive(Debug)]
pub(crate) struct Recovered {
    /// The segment, truncated to its last whole valid message.
    pub segment: Segment,
    /// Its index, rebuilt from the scan.
    pub index: OffsetIndex,
    /// Offset of the next message: last valid offset + 1, or the base offset
    /// for an empty segment.
    pub next_offset: i64,
    /// Bytes cut off the end as a torn tail (0 if none).
    pub truncated: u64,
}

/// Where the valid messages of a segment end, from a scan of its bytes.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Scan {
    /// Start position and length of every valid message, in order.
    pub messages: Vec<(u64, u64)>,
    /// End of the last valid message: where a torn tail starts.
    pub valid_end: u64,
}

/// Recovers the active segment `base_offset` in `dir` (module docs): scan,
/// truncate a torn tail (fsynced), rebuild the `.index` (created if
/// missing). Fails with `Io(InvalidData)` on corruption before the tail, and
/// with the I/O error if a file cannot be opened, read or fixed.
///
/// The `.index` file is replaced; the caller fsyncs `dir` afterwards, since
/// that may be a new directory entry.
pub(crate) fn recover_active(
    dir: &Path,
    base_offset: i64,
    config: &LogConfig,
) -> Result<Recovered> {
    let mut segment = Segment::open(dir, base_offset)?;
    let size = segment.size();
    let mut bytes = vec![0; usize::try_from(size).map_err(io::Error::other)?];
    segment.file().read_exact_at(&mut bytes, 0)?;
    let scan = scan(&mut bytes, base_offset, config.max_message_bytes)
        .map_err(|msg| corrupt(dir, base_offset, msg))?;

    let truncated = size - scan.valid_end;
    if truncated > 0 {
        segment.truncate(scan.valid_end)?;
        segment.sync()?;
    }

    // The old index may be stale or torn (not fsynced per append): rebuild.
    let index_path = dir.join(file_name(base_offset, INDEX_EXTENSION));
    match fs::remove_file(&index_path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    let mut index = OffsetIndex::create(
        dir,
        base_offset,
        config.index_interval_bytes,
        config.index_capacity(),
    )?;
    for (offset, &(position, len)) in (base_offset..).zip(&scan.messages) {
        index.on_append(offset, position, len)?;
    }
    index.sync()?;

    Ok(Recovered {
        segment,
        index,
        next_offset: base_offset + scan.messages.len() as i64,
        truncated,
    })
}

/// Scans a segment's bytes from position 0 (module docs). `Err` describes
/// corruption before the tail. `bytes` is only used as scratch space by the
/// CRC check, which rewrites each message's offset with the value it
/// already holds.
pub(crate) fn scan(
    bytes: &mut [u8],
    base_offset: i64,
    max_message_bytes: u64,
) -> std::result::Result<Scan, String> {
    let mut messages = Vec::new();
    let mut pos = 0usize;
    let mut expected = base_offset;
    while pos < bytes.len() {
        let rest = bytes.len() - pos;
        if rest < LOG_OVERHEAD {
            break; // incomplete header: torn tail
        }
        let offset = i64::from_be_bytes(read_array(&bytes[pos..pos + 8]));
        let size = i32::from_be_bytes(read_array(&bytes[pos + 8..pos + LOG_OVERHEAD]));
        let invalid = |why: String| -> std::result::Result<Scan, String> {
            Err(format!("{why} at position {pos}"))
        };
        let Some(len) = usize::try_from(size)
            .ok()
            .filter(|&n| n >= MIN_MESSAGE_SIZE && (LOG_OVERHEAD + n) as u64 <= max_message_bytes)
            .map(|n| LOG_OVERHEAD + n)
        else {
            if zeros(&bytes[pos..]) {
                break;
            }
            return invalid(format!("message size {size} out of range"));
        };
        if len > rest {
            break; // incomplete message: torn tail
        }
        let message = &mut bytes[pos..pos + len];
        // Validates size, CRC, magic and attributes; stamps `offset`, which
        // is the value already there, so nothing changes.
        if let Err(e) = assign_offsets(message, offset) {
            if zeros(&bytes[pos..]) {
                break;
            }
            return invalid(format!("invalid message ({e})"));
        }
        if offset != expected {
            return invalid(format!("offset {offset}, expected {expected}"));
        }
        messages.push((pos as u64, len as u64));
        pos += len;
        expected += 1;
    }
    Ok(Scan {
        messages,
        valid_end: pos as u64,
    })
}

fn zeros(bytes: &[u8]) -> bool {
    bytes.iter().all(|&b| b == 0)
}

/// Copies `N` bytes out of a slice of exactly that length.
fn read_array<const N: usize>(slice: &[u8]) -> [u8; N] {
    let mut out = [0; N];
    out.copy_from_slice(slice);
    out
}

fn corrupt(dir: &Path, base_offset: i64, msg: String) -> StorageError {
    StorageError::Io(io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "{}: segment {base_offset} is corrupt before its tail: {msg}",
            dir.display()
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::Log;
    use crate::segment::LOG_EXTENSION;
    use crate::testing::{break_crc, encode_message, message_set};
    use mk_protocol::decode_message_set;

    /// Dense index, so rebuilt entries are compared over many entries.
    fn config() -> LogConfig {
        LogConfig {
            segment_bytes: 1024 * 1024,
            index_interval_bytes: 64,
            ..Default::default()
        }
    }

    /// A partition dir whose segment 0 holds `n` messages (values 0..n as
    /// u32), written through `Log` like the broker does. Returns the dir and
    /// the `.log` bytes.
    fn written(n: u32) -> (tempfile::TempDir, Vec<u8>) {
        let dir = tempfile::tempdir().unwrap();
        let log = Log::create(dir.path(), config()).unwrap();
        for i in 0..n {
            log.append(&mut message_set(&[&i.to_be_bytes()])).unwrap();
        }
        drop(log);
        let bytes = fs::read(log_path(dir.path(), 0)).unwrap();
        (dir, bytes)
    }

    fn log_path(dir: &Path, base: i64) -> std::path::PathBuf {
        dir.join(file_name(base, LOG_EXTENSION))
    }

    fn index_entries(dir: &Path, base: i64, segment_size: u64) -> Vec<crate::index::IndexEntry> {
        let c = config();
        OffsetIndex::open(
            dir,
            base,
            c.index_interval_bytes,
            segment_size,
            c.index_capacity(),
        )
        .unwrap()
        .entries()
    }

    /// Length of one test message (a 4-byte value).
    fn one() -> usize {
        encode_message(None, Some(&[0; 4])).len()
    }

    fn assert_corrupt(dir: &Path) {
        let err = recover_active(dir, 0, &config()).unwrap_err();
        match &err {
            StorageError::Io(e) => assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{err}"),
            other => panic!("expected InvalidData, got {other}"),
        }
        assert!(err.to_string().contains("corrupt before its tail"), "{err}");
    }

    #[test]
    fn clean_segment_recovers_unchanged_with_the_same_index() {
        let (dir, bytes) = written(200);
        let before = index_entries(dir.path(), 0, bytes.len() as u64);
        assert!(before.len() > 20);

        let r = recover_active(dir.path(), 0, &config()).unwrap();
        assert_eq!((r.next_offset, r.truncated), (200, 0));
        assert_eq!(r.segment.size(), bytes.len() as u64);
        assert_eq!(r.index.entries(), before);
        assert_eq!(fs::read(log_path(dir.path(), 0)).unwrap(), bytes);
        // The rebuilt .index on disk matches too.
        drop(r);
        assert_eq!(index_entries(dir.path(), 0, bytes.len() as u64), before);
    }

    #[test]
    fn every_torn_tail_cut_is_truncated_to_the_last_whole_message() {
        let (dir, bytes) = written(5);
        let last = 4 * one();
        for cut in last + 1..bytes.len() {
            fs::write(log_path(dir.path(), 0), &bytes[..cut]).unwrap();
            let r = recover_active(dir.path(), 0, &config()).unwrap();
            assert_eq!(r.next_offset, 4, "cut {cut}");
            assert_eq!(r.truncated, (cut - last) as u64, "cut {cut}");
            assert_eq!(r.segment.size(), last as u64, "cut {cut}");
            assert_eq!(
                fs::metadata(log_path(dir.path(), 0)).unwrap().len(),
                last as u64
            );
        }
    }

    #[test]
    fn zero_tails_are_truncated() {
        let (dir, bytes) = written(5);
        // Zeros after the last message (file extended, never written).
        let mut extended = bytes.clone();
        extended.extend_from_slice(&[0; 4096]);
        fs::write(log_path(dir.path(), 0), &extended).unwrap();
        let r = recover_active(dir.path(), 0, &config()).unwrap();
        assert_eq!((r.next_offset, r.truncated), (5, 4096));

        // The whole last message zeroed, file length kept.
        let mut zeroed = bytes.clone();
        zeroed[4 * one()..].fill(0);
        fs::write(log_path(dir.path(), 0), &zeroed).unwrap();
        let r = recover_active(dir.path(), 0, &config()).unwrap();
        assert_eq!((r.next_offset, r.segment.size()), (4, (4 * one()) as u64));
    }

    #[test]
    fn corruption_before_the_tail_fails() {
        let (dir, bytes) = written(5);
        let path = log_path(dir.path(), 0);

        // Bad CRC in a middle message.
        let mut middle = bytes.clone();
        middle[3 * one() - 1] ^= 1;
        fs::write(&path, &middle).unwrap();
        assert_corrupt(dir.path());

        // Bad CRC in the last, complete message: not a torn write (a+).
        let mut last = bytes.clone();
        break_crc(&mut last);
        fs::write(&path, &last).unwrap();
        assert_corrupt(dir.path());

        // Offset not previous + 1 (offset is outside the CRC).
        let mut renumbered = bytes.clone();
        renumbered[2 * one()..2 * one() + 8].copy_from_slice(&99i64.to_be_bytes());
        fs::write(&path, &renumbered).unwrap();
        assert_corrupt(dir.path());

        // Non-zero garbage with a nonsense size after the last message.
        let mut garbage = bytes.clone();
        garbage.extend_from_slice(&[0xFF; 20]);
        fs::write(&path, &garbage).unwrap();
        assert_corrupt(dir.path());

        // A corrupt segment is left as it was: nothing truncated.
        assert_eq!(fs::read(&path).unwrap(), garbage);
    }

    #[test]
    fn short_garbage_tail_is_an_incomplete_header() {
        let (dir, mut bytes) = written(3);
        bytes.extend_from_slice(&[0xAB; 11]);
        fs::write(log_path(dir.path(), 0), &bytes).unwrap();
        let r = recover_active(dir.path(), 0, &config()).unwrap();
        assert_eq!((r.next_offset, r.truncated), (3, 11));
    }

    #[test]
    fn empty_segment_and_missing_index() {
        let (dir, _) = written(0);
        fs::remove_file(dir.path().join(file_name(0, INDEX_EXTENSION))).unwrap();
        let r = recover_active(dir.path(), 0, &config()).unwrap();
        assert_eq!((r.next_offset, r.truncated, r.segment.size()), (0, 0, 0));
        assert!(r.index.is_empty());
        assert!(dir.path().join(file_name(0, INDEX_EXTENSION)).exists());
    }

    #[test]
    fn torn_index_is_ignored_and_rebuilt() {
        let (dir, bytes) = written(100);
        let before = index_entries(dir.path(), 0, bytes.len() as u64);
        // 5 stray bytes: length no longer a multiple of 8.
        let index = dir.path().join(file_name(0, INDEX_EXTENSION));
        let mut raw = fs::read(&index).unwrap();
        raw.extend_from_slice(&[1, 2, 3, 4, 5]);
        fs::write(&index, raw).unwrap();
        let r = recover_active(dir.path(), 0, &config()).unwrap();
        assert_eq!(r.index.entries(), before);
    }

    #[test]
    fn nonzero_base_offset() {
        let dir = tempfile::tempdir().unwrap();
        let mut segment = Segment::create(dir.path(), 6).unwrap();
        let mut set = message_set(&[b"six", b"seven"]);
        assign_offsets(&mut set, 6).unwrap();
        segment.append(&set).unwrap();
        drop(segment);
        let r = recover_active(dir.path(), 6, &config()).unwrap();
        assert_eq!(r.next_offset, 8);
        // Offsets that do not start at the base offset are corruption.
        assert!(recover_active(dir.path(), 5, &config()).is_err());
    }

    #[test]
    fn message_over_max_size_is_corruption() {
        let (dir, _) = written(2);
        let small = LogConfig {
            max_message_bytes: (one() - 1) as u64,
            ..config()
        };
        assert!(recover_active(dir.path(), 0, &small).is_err());
    }

    #[test]
    fn scan_leaves_the_bytes_unchanged_and_reports_message_bounds() {
        let (_dir, bytes) = written(3);
        let mut copy = bytes.clone();
        let scan = scan(&mut copy, 0, config().max_message_bytes).unwrap();
        assert_eq!(copy, bytes);
        let n = one() as u64;
        assert_eq!(scan.messages, [(0, n), (n, n), (2 * n, n)]);
        assert_eq!(scan.valid_end, 3 * n);
        let decoded = decode_message_set(bytes.into()).unwrap();
        assert_eq!(decoded.len(), 3);
    }
}
