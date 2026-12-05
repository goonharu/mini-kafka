//! Sparse offset index for one segment (storage contract §5).
//!
//! The `.index` file is a sequence of 8-byte entries, big-endian like the wire
//! protocol:
//!
//! ```text
//! entry = relative_offset:u32  position:u32
//! ```
//!
//! `relative_offset` is the message's offset minus the segment's base offset,
//! and `position` is where that message starts in the segment's `.log` file.
//! There is no header. Entries are strictly increasing in both fields.
//!
//! An entry is added once `interval_bytes` of log have been written since the
//! previous one, so finding an offset scans at most about `interval_bytes`
//! (plus one message) of log. The segment start `(base_offset, 0)` is never
//! stored: lookup falls back to it when no entry is at or below the target.
//!
//! The same entries live in memory as a sorted `Vec`, so lookups never touch
//! the file; the file only exists so they need not be rebuilt on open.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::segment::{INDEX_EXTENSION, file_name};

/// Size of one index entry on disk.
pub const ENTRY_SIZE: usize = 8;

/// One index entry: a message's offset (relative to the segment's base
/// offset) and its byte position in the segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexEntry {
    /// Message offset minus the segment's base offset.
    pub relative_offset: u32,
    /// Byte position of the message in the segment's `.log` file.
    pub position: u32,
}

impl IndexEntry {
    fn to_bytes(self) -> [u8; ENTRY_SIZE] {
        let mut buf = [0; ENTRY_SIZE];
        buf[..4].copy_from_slice(&self.relative_offset.to_be_bytes());
        buf[4..].copy_from_slice(&self.position.to_be_bytes());
        buf
    }

    fn from_bytes(buf: [u8; ENTRY_SIZE]) -> IndexEntry {
        let [a, b, c, d, e, f, g, h] = buf;
        IndexEntry {
            relative_offset: u32::from_be_bytes([a, b, c, d]),
            position: u32::from_be_bytes([e, f, g, h]),
        }
    }
}

/// A segment's sparse offset index, in memory and in its `.index` file.
#[derive(Debug)]
pub struct OffsetIndex {
    base_offset: i64,
    path: PathBuf,
    file: File,
    entries: Vec<IndexEntry>,
    interval_bytes: u64,
    /// Log bytes from the last indexed position (or 0) to the segment's end.
    bytes_since_entry: u64,
}

impl OffsetIndex {
    /// Creates a new, empty index file for the segment at `base_offset`.
    /// Fails if the file already exists.
    pub fn create(dir: &Path, base_offset: i64, interval_bytes: u64) -> io::Result<OffsetIndex> {
        let path = dir.join(file_name(base_offset, INDEX_EXTENSION));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(OffsetIndex {
            base_offset,
            path,
            file,
            entries: Vec::new(),
            interval_bytes,
            bytes_since_entry: 0,
        })
    }

    /// Opens an existing index file and loads its entries.
    ///
    /// `segment_size` is the current size of the matching `.log` file; it tells
    /// the index how far the log has grown since its last entry.
    ///
    /// Fails with `InvalidData` if the file length is not a multiple of 8,
    /// entries are not strictly increasing, or an entry points past
    /// `segment_size`. Rebuilding a bad index from the log is crash recovery
    /// (§9, milestone M3).
    pub fn open(
        dir: &Path,
        base_offset: i64,
        interval_bytes: u64,
        segment_size: u64,
    ) -> io::Result<OffsetIndex> {
        let path = dir.join(file_name(base_offset, INDEX_EXTENSION));
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        let len = file.metadata()?.len();
        if len % ENTRY_SIZE as u64 != 0 {
            return Err(invalid_data(format!(
                "{}: length {len} is not a multiple of {ENTRY_SIZE}",
                path.display()
            )));
        }
        let mut bytes = vec![0; usize::try_from(len).map_err(invalid_data)?];
        file.read_exact_at(&mut bytes, 0)?;

        let mut entries: Vec<IndexEntry> = Vec::with_capacity(bytes.len() / ENTRY_SIZE);
        for chunk in bytes.chunks_exact(ENTRY_SIZE) {
            let mut buf = [0; ENTRY_SIZE];
            buf.copy_from_slice(chunk);
            let entry = IndexEntry::from_bytes(buf);
            if let Some(prev) = entries.last()
                && (entry.relative_offset <= prev.relative_offset
                    || entry.position <= prev.position)
            {
                return Err(invalid_data(format!(
                    "{}: entry {entry:?} does not follow {prev:?}",
                    path.display()
                )));
            }
            if u64::from(entry.position) >= segment_size {
                return Err(invalid_data(format!(
                    "{}: entry {entry:?} points past the segment end {segment_size}",
                    path.display()
                )));
            }
            entries.push(entry);
        }

        let last_position = entries.last().map_or(0, |e| u64::from(e.position));
        Ok(OffsetIndex {
            base_offset,
            path,
            file,
            entries,
            interval_bytes,
            bytes_since_entry: segment_size - last_position,
        })
    }

    /// Path of the `.index` file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The entries, in increasing order.
    pub fn entries(&self) -> &[IndexEntry] {
        &self.entries
    }

    /// Records that the message at `offset` was appended at `position` and
    /// takes `len` bytes. The `Log` calls this for every message, in order.
    ///
    /// Adds an entry for this message if at least `interval_bytes` of log were
    /// written since the last entry. Returns whether an entry was added.
    ///
    /// Fails with `InvalidInput` if the relative offset or the position does
    /// not fit in a `u32` (segments are capped at 2 GiB by config, §12), and
    /// with the I/O error if the entry cannot be written. In both cases the
    /// index is left unchanged.
    pub fn on_append(&mut self, offset: i64, position: u64, len: u64) -> io::Result<bool> {
        let mut added = false;
        if self.bytes_since_entry >= self.interval_bytes && position > 0 {
            let entry = IndexEntry {
                relative_offset: u32::try_from(offset - self.base_offset).map_err(invalid_input)?,
                position: u32::try_from(position).map_err(invalid_input)?,
            };
            let at = (self.entries.len() * ENTRY_SIZE) as u64;
            if let Err(err) = self.file.write_all_at(&entry.to_bytes(), at) {
                // Same rule as Segment::append: keep the file length in step
                // with the in-memory entries.
                let _ = self.file.set_len(at);
                return Err(err);
            }
            self.entries.push(entry);
            self.bytes_since_entry = 0;
            added = true;
        }
        self.bytes_since_entry += len;
        Ok(added)
    }

    /// Where to start scanning for `target`: the offset and position of the
    /// last entry at or below it, or `(base_offset, 0)` if there is none.
    ///
    /// The caller then reads message headers forward from that position.
    /// `target` below the base offset also returns the segment start; the `Log`
    /// only asks for offsets inside this segment.
    pub fn lookup(&self, target: i64) -> (i64, u64) {
        let Ok(relative) = u32::try_from(target - self.base_offset) else {
            return if target < self.base_offset {
                (self.base_offset, 0)
            } else {
                self.last_or_start()
            };
        };
        let n = self
            .entries
            .partition_point(|e| e.relative_offset <= relative);
        match n.checked_sub(1).map(|i| self.entries[i]) {
            Some(e) => (
                self.base_offset + i64::from(e.relative_offset),
                u64::from(e.position),
            ),
            None => (self.base_offset, 0),
        }
    }

    fn last_or_start(&self) -> (i64, u64) {
        self.entries.last().map_or((self.base_offset, 0), |e| {
            (
                self.base_offset + i64::from(e.relative_offset),
                u64::from(e.position),
            )
        })
    }
}

fn invalid_data<E>(err: E) -> io::Error
where
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    io::Error::new(io::ErrorKind::InvalidData, err)
}

fn invalid_input<E>(err: E) -> io::Error
where
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    io::Error::new(io::ErrorKind::InvalidInput, err)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Appends `count` messages of `len` bytes starting at `base`, the way the
    /// `Log` will, and returns the positions they landed at.
    fn feed(index: &mut OffsetIndex, base: i64, count: i64, len: u64) -> Vec<u64> {
        (0..count)
            .map(|i| {
                let position = i as u64 * len;
                index.on_append(base + i, position, len).unwrap();
                position
            })
            .collect()
    }

    #[test]
    fn entry_bytes_round_trip_big_endian() {
        let e = IndexEntry {
            relative_offset: 0x0102_0304,
            position: 0x0A0B_0C0D,
        };
        assert_eq!(e.to_bytes(), [1, 2, 3, 4, 0xA, 0xB, 0xC, 0xD]);
        assert_eq!(IndexEntry::from_bytes(e.to_bytes()), e);
    }

    #[test]
    fn adds_an_entry_every_interval_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 100, 4096).unwrap();
        // 1000-byte messages: entries at the first message after each 4096 bytes.
        feed(&mut index, 100, 20, 1000);
        let got: Vec<(u32, u32)> = index
            .entries()
            .iter()
            .map(|e| (e.relative_offset, e.position))
            .collect();
        assert_eq!(got, [(5, 5000), (10, 10_000), (15, 15_000)]);
    }

    #[test]
    fn message_larger_than_interval_gets_the_next_entry() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 0, 100).unwrap();
        assert!(!index.on_append(0, 0, 500).unwrap()); // start is implicit
        assert!(index.on_append(1, 500, 10).unwrap());
        assert!(!index.on_append(2, 510, 10).unwrap());
    }

    #[test]
    fn lookup_finds_last_entry_at_or_below_target() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 100, 4096).unwrap();
        feed(&mut index, 100, 20, 1000);
        assert_eq!(index.lookup(100), (100, 0)); // before first entry
        assert_eq!(index.lookup(104), (100, 0));
        assert_eq!(index.lookup(105), (105, 5000)); // exact hit
        assert_eq!(index.lookup(109), (105, 5000));
        assert_eq!(index.lookup(119), (115, 15_000));
        assert_eq!(index.lookup(10_000), (115, 15_000)); // past the end
        assert_eq!(index.lookup(5), (100, 0)); // below the base
        assert_eq!(index.lookup(i64::MAX), (115, 15_000)); // relative > u32
    }

    #[test]
    fn empty_index_lookup_is_segment_start() {
        let dir = tempfile::tempdir().unwrap();
        let index = OffsetIndex::create(dir.path(), 7, 4096).unwrap();
        assert_eq!(index.lookup(7), (7, 0));
        assert_eq!(index.lookup(50), (7, 0));
    }

    #[test]
    fn file_holds_exactly_the_entries() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 0, 4096).unwrap();
        feed(&mut index, 0, 20, 1000);
        assert!(index.path().ends_with("00000000000000000000.index"));
        let bytes = std::fs::read(index.path()).unwrap();
        assert_eq!(bytes.len(), 3 * ENTRY_SIZE);
        assert_eq!(&bytes[..ENTRY_SIZE], &[0, 0, 0, 5, 0, 0, 0x13, 0x88]); // (5, 5000)
    }

    #[test]
    fn open_reloads_entries_and_keeps_the_interval_going() {
        let dir = tempfile::tempdir().unwrap();
        let mut created = OffsetIndex::create(dir.path(), 0, 4096).unwrap();
        feed(&mut created, 0, 17, 1000); // entries at 5, 10, 15; 2000 bytes since
        let expected = created.entries().to_vec();
        drop(created);

        let mut index = OffsetIndex::open(dir.path(), 0, 4096, 17_000).unwrap();
        assert_eq!(index.entries(), expected);
        // 3000 bytes since entry 15 after message 17, so message 20 gets the next one.
        assert!(!index.on_append(17, 17_000, 1000).unwrap());
        assert!(!index.on_append(18, 18_000, 1000).unwrap());
        assert!(!index.on_append(19, 19_000, 1000).unwrap());
        assert!(index.on_append(20, 20_000, 1000).unwrap());
    }

    #[test]
    fn create_refuses_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        OffsetIndex::create(dir.path(), 0, 4096).unwrap();
        let err = OffsetIndex::create(dir.path(), 0, 4096).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    }

    fn write_index(dir: &Path, entries: &[(u32, u32)], extra: &[u8]) {
        let mut bytes: Vec<u8> = entries
            .iter()
            .flat_map(|&(r, p)| {
                IndexEntry {
                    relative_offset: r,
                    position: p,
                }
                .to_bytes()
            })
            .collect();
        bytes.extend_from_slice(extra);
        std::fs::write(dir.join(file_name(0, INDEX_EXTENSION)), bytes).unwrap();
    }

    #[test]
    fn open_rejects_torn_file() {
        let dir = tempfile::tempdir().unwrap();
        write_index(dir.path(), &[(5, 5000)], &[0, 0, 0]);
        let err = OffsetIndex::open(dir.path(), 0, 4096, 10_000).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn open_rejects_unordered_entries() {
        let dir = tempfile::tempdir().unwrap();
        write_index(dir.path(), &[(5, 5000), (5, 6000)], &[]);
        let err = OffsetIndex::open(dir.path(), 0, 4096, 10_000).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn open_rejects_entry_past_segment_end() {
        let dir = tempfile::tempdir().unwrap();
        write_index(dir.path(), &[(5, 5000)], &[]);
        let err = OffsetIndex::open(dir.path(), 0, 4096, 5000).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn on_append_rejects_position_over_u32_and_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 0, 0).unwrap();
        let err = index.on_append(1, u64::from(u32::MAX) + 1, 10).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(index.entries().is_empty());
        assert_eq!(std::fs::metadata(index.path()).unwrap().len(), 0);
    }
}
