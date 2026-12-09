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
//! # In memory: a pre-allocated, append-only buffer
//!
//! Entries live in an [`IndexBuf`]: a fixed number of slots allocated when
//! the segment is created and never resized, so adding an entry never copies
//! or moves existing ones. Each slot is an `AtomicU64` holding one packed
//! entry. The single writer (the `Log`, under its writer lock) fills slots in
//! order; readers hold an [`IndexView`] = the buffer plus the number of
//! entries `len` that were valid when their `LogEnd` snapshot was published,
//! and only ever read `slots[..len]`.
//!
//! Why that is safe without locks or `unsafe`:
//! - A slot is written once and then never changed while any published
//!   snapshot covers it (slots past the published `len` may be rewritten
//!   after a rolled-back append, but no reader can see those).
//! - The writer stores a slot *before* it publishes a snapshot whose `len`
//!   covers it, and publishing goes through the `Log`'s `RwLock`: the lock's
//!   release/acquire pair makes the slot store happen-before any reader that
//!   obtained that snapshot. So `Relaxed` loads of `slots[..len]` see the
//!   final values.
//! - Slots are atomics, so even a reader looking at a slot the writer is
//!   storing concurrently would be a race-free read, not undefined behaviour;
//!   the `len` rule just means it never happens.
//!
//! When the buffer is full, new entries are skipped: the index gets sparser
//! (lookups scan further) but stays correct. The `Log` sizes the buffer so a
//! segment within `segment_bytes` never fills it (`LogConfig::index_capacity`).

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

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
        self.pack().to_be_bytes()
    }

    fn from_bytes(buf: [u8; ENTRY_SIZE]) -> IndexEntry {
        IndexEntry::unpack(u64::from_be_bytes(buf))
    }

    /// The in-memory slot value: `relative_offset` in the high half.
    /// Same layout as the file entry read as one big-endian `u64`.
    fn pack(self) -> u64 {
        (u64::from(self.relative_offset) << 32) | u64::from(self.position)
    }

    fn unpack(slot: u64) -> IndexEntry {
        IndexEntry {
            relative_offset: (slot >> 32) as u32,
            position: slot as u32, // low 32 bits, truncation intended
        }
    }
}

/// The fixed-size slot buffer shared by the writer and readers (see module docs).
#[derive(Debug)]
pub struct IndexBuf {
    slots: Box<[AtomicU64]>,
}

impl IndexBuf {
    fn with_capacity(capacity: usize) -> IndexBuf {
        IndexBuf {
            slots: (0..capacity).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    /// Number of slots; never changes.
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    fn get(&self, i: usize) -> IndexEntry {
        // Relaxed is enough: see the module docs for the happens-before edge.
        IndexEntry::unpack(self.slots[i].load(Ordering::Relaxed))
    }
}

/// A reader's view of an index: the shared buffer and how many entries are
/// valid in it. Cheap to clone; never changes once made.
#[derive(Debug, Clone)]
pub struct IndexView {
    base_offset: i64,
    buf: Arc<IndexBuf>,
    len: usize,
}

impl IndexView {
    /// Number of valid entries in this view.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Where to start scanning for `target`: the offset and position of the
    /// last entry at or below it, or `(base_offset, 0)` if there is none.
    ///
    /// The caller then reads message headers forward from that position.
    /// `target` below the base offset also returns the segment start; the
    /// `Log` only asks for offsets inside this segment.
    pub fn lookup(&self, target: i64) -> (i64, u64) {
        let relative = match u32::try_from(target - self.base_offset) {
            Ok(r) => r,
            Err(_) if target < self.base_offset => return (self.base_offset, 0),
            Err(_) => u32::MAX,
        };
        // Binary search over slots[..len] for the first entry above `relative`.
        let (mut lo, mut hi) = (0, self.len);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.buf.get(mid).relative_offset <= relative {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        match lo.checked_sub(1) {
            Some(i) => {
                let e = self.buf.get(i);
                (
                    self.base_offset + i64::from(e.relative_offset),
                    u64::from(e.position),
                )
            }
            None => (self.base_offset, 0),
        }
    }

    /// The valid entries, copied out (for tests and debugging).
    pub fn entries(&self) -> Vec<IndexEntry> {
        (0..self.len).map(|i| self.buf.get(i)).collect()
    }
}

/// Writer-side state saved before an append, to undo it if the append fails.
#[derive(Debug, Clone, Copy)]
pub struct IndexMark {
    len: usize,
    bytes_since_entry: u64,
}

/// A segment's sparse offset index: the writer side, owning the `.index` file.
#[derive(Debug)]
pub struct OffsetIndex {
    base_offset: i64,
    path: PathBuf,
    file: File,
    buf: Arc<IndexBuf>,
    len: usize,
    interval_bytes: u64,
    /// Log bytes from the last indexed position (or 0) to the segment's end.
    bytes_since_entry: u64,
}

impl OffsetIndex {
    /// Creates a new, empty index file for the segment at `base_offset`, with
    /// room for `capacity` entries in memory. Fails if the file already exists.
    pub fn create(
        dir: &Path,
        base_offset: i64,
        interval_bytes: u64,
        capacity: usize,
    ) -> io::Result<OffsetIndex> {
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
            buf: Arc::new(IndexBuf::with_capacity(capacity)),
            len: 0,
            interval_bytes,
            bytes_since_entry: 0,
        })
    }

    /// Opens an existing index file and loads its entries.
    ///
    /// `segment_size` is the current size of the matching `.log` file; it tells
    /// the index how far the log has grown since its last entry. The buffer
    /// gets `capacity` slots, or more if the file already holds more entries.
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
        capacity: usize,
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
            let mut raw = [0; ENTRY_SIZE];
            raw.copy_from_slice(chunk);
            let entry = IndexEntry::from_bytes(raw);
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

        let buf = IndexBuf::with_capacity(capacity.max(entries.len()));
        for (slot, entry) in buf.slots.iter().zip(&entries) {
            slot.store(entry.pack(), Ordering::Relaxed);
        }
        let last_position = entries.last().map_or(0, |e| u64::from(e.position));
        Ok(OffsetIndex {
            base_offset,
            path,
            file,
            buf: Arc::new(buf),
            len: entries.len(),
            interval_bytes,
            bytes_since_entry: segment_size - last_position,
        })
    }

    /// Path of the `.index` file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Number of entries written so far.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether no entry has been written yet.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Number of slots in the in-memory buffer.
    pub fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    /// A reader view covering every entry written so far. The `Log` publishes
    /// this in its `LogEnd` snapshot.
    pub fn view(&self) -> IndexView {
        IndexView {
            base_offset: self.base_offset,
            buf: Arc::clone(&self.buf),
            len: self.len,
        }
    }

    /// Flushes the `.index` file to disk (`fdatasync`; `F_FULLFSYNC` on macOS).
    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    /// Records that the message at `offset` was appended at `position` and
    /// takes `len` bytes. The `Log` calls this for every message, in order.
    ///
    /// Adds an entry for this message if at least `interval_bytes` of log were
    /// written since the last entry and the buffer has a free slot. Returns
    /// whether an entry was added.
    ///
    /// Fails with `InvalidInput` if the relative offset or the position does
    /// not fit in a `u32` (segments are capped at 2 GiB by config, §12), and
    /// with the I/O error if the entry cannot be written. In both cases the
    /// index is left unchanged.
    pub fn on_append(&mut self, offset: i64, position: u64, len: u64) -> io::Result<bool> {
        let mut added = false;
        if self.bytes_since_entry >= self.interval_bytes
            && position > 0
            && self.len < self.buf.capacity()
        {
            let entry = IndexEntry {
                relative_offset: u32::try_from(offset - self.base_offset).map_err(invalid_input)?,
                position: u32::try_from(position).map_err(invalid_input)?,
            };
            let at = (self.len * ENTRY_SIZE) as u64;
            if let Err(err) = self.file.write_all_at(&entry.to_bytes(), at) {
                // Same rule as Segment::append: keep the file length in step
                // with the entries.
                let _ = self.file.set_len(at);
                return Err(err);
            }
            // Store the slot before `len` grows: `len` is only published to
            // readers later, through the Log's snapshot (module docs).
            self.buf.slots[self.len].store(entry.pack(), Ordering::Relaxed);
            self.len += 1;
            self.bytes_since_entry = 0;
            added = true;
        }
        self.bytes_since_entry += len;
        Ok(added)
    }

    /// Saves the current state, to undo the appends that follow.
    pub fn mark(&self) -> IndexMark {
        IndexMark {
            len: self.len,
            bytes_since_entry: self.bytes_since_entry,
        }
    }

    /// Undoes every `on_append` since `mark`: drops the entries added since
    /// and truncates the file to match. The in-memory state is restored even
    /// if the truncate fails (it only leaves bytes the next entry
    /// overwrites); its result is returned for callers that must report it.
    ///
    /// Slots past the restored `len` were never published, so reusing them is
    /// invisible to readers.
    pub fn rollback(&mut self, mark: IndexMark) -> io::Result<()> {
        self.len = mark.len;
        self.bytes_since_entry = mark.bytes_since_entry;
        self.file.set_len((mark.len * ENTRY_SIZE) as u64)
    }

    /// Where to start scanning for `target`; see [`IndexView::lookup`].
    pub fn lookup(&self, target: i64) -> (i64, u64) {
        self.view().lookup(target)
    }

    /// The entries written so far, copied out (for tests and debugging).
    pub fn entries(&self) -> Vec<IndexEntry> {
        self.view().entries()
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

    const CAP: usize = 1024;

    /// Appends `count` messages of `len` bytes starting at `base`, the way the
    /// `Log` will.
    fn feed(index: &mut OffsetIndex, base: i64, count: i64, len: u64) {
        for i in 0..count {
            index.on_append(base + i, i as u64 * len, len).unwrap();
        }
    }

    fn pairs(entries: &[IndexEntry]) -> Vec<(u32, u32)> {
        entries
            .iter()
            .map(|e| (e.relative_offset, e.position))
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
        assert_eq!(IndexEntry::unpack(e.pack()), e);
    }

    #[test]
    fn adds_an_entry_every_interval_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 100, 4096, CAP).unwrap();
        // 1000-byte messages: entries at the first message after each 4096 bytes.
        feed(&mut index, 100, 20, 1000);
        assert_eq!(
            pairs(&index.entries()),
            [(5, 5000), (10, 10_000), (15, 15_000)]
        );
    }

    #[test]
    fn message_larger_than_interval_gets_the_next_entry() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 0, 100, CAP).unwrap();
        assert!(!index.on_append(0, 0, 500).unwrap()); // start is implicit
        assert!(index.on_append(1, 500, 10).unwrap());
        assert!(!index.on_append(2, 510, 10).unwrap());
    }

    #[test]
    fn lookup_finds_last_entry_at_or_below_target() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 100, 4096, CAP).unwrap();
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
        let index = OffsetIndex::create(dir.path(), 7, 4096, CAP).unwrap();
        assert_eq!(index.lookup(7), (7, 0));
        assert_eq!(index.lookup(50), (7, 0));
    }

    #[test]
    fn view_is_frozen_at_its_len() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 0, 100, CAP).unwrap();
        feed(&mut index, 0, 3, 100); // entries at 1, 2
        let old = index.view();
        index.on_append(3, 300, 100).unwrap(); // entry at 3
        assert_eq!(old.len(), 2);
        assert_eq!(old.lookup(3), (2, 200)); // does not see the new entry
        assert_eq!(index.view().lookup(3), (3, 300));
    }

    #[test]
    fn full_buffer_skips_entries_and_lookup_stays_correct() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 0, 100, 3).unwrap();
        assert_eq!(index.capacity(), 3);
        feed(&mut index, 0, 10, 100); // would want entries at 1..=9
        assert_eq!(pairs(&index.entries()), [(1, 100), (2, 200), (3, 300)]);
        assert_eq!(index.capacity(), 3); // never grows
        assert_eq!(index.lookup(9), (3, 300)); // scan starts earlier, still valid
        let file_len = std::fs::metadata(index.path()).unwrap().len();
        assert_eq!(file_len, 3 * ENTRY_SIZE as u64);
    }

    #[test]
    fn rollback_drops_entries_since_mark() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 0, 100, CAP).unwrap();
        feed(&mut index, 0, 2, 100); // entry at 1
        let mark = index.mark();
        index.on_append(2, 200, 100).unwrap(); // entry at 2
        index.rollback(mark).unwrap();
        assert_eq!(pairs(&index.entries()), [(1, 100)]);
        let file_len = std::fs::metadata(index.path()).unwrap().len();
        assert_eq!(file_len, ENTRY_SIZE as u64);
        // The same append again gives the same entry in the reused slot.
        assert!(index.on_append(2, 200, 100).unwrap());
        assert_eq!(pairs(&index.entries()), [(1, 100), (2, 200)]);
    }

    #[test]
    fn file_holds_exactly_the_entries() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 0, 4096, CAP).unwrap();
        feed(&mut index, 0, 20, 1000);
        assert!(index.path().ends_with("00000000000000000000.index"));
        let bytes = std::fs::read(index.path()).unwrap();
        assert_eq!(bytes.len(), 3 * ENTRY_SIZE);
        assert_eq!(&bytes[..ENTRY_SIZE], &[0, 0, 0, 5, 0, 0, 0x13, 0x88]); // (5, 5000)
    }

    #[test]
    fn open_reloads_entries_and_keeps_the_interval_going() {
        let dir = tempfile::tempdir().unwrap();
        let mut created = OffsetIndex::create(dir.path(), 0, 4096, CAP).unwrap();
        feed(&mut created, 0, 17, 1000); // entries at 5, 10, 15; 2000 bytes since
        let expected = created.entries();
        drop(created);

        let mut index = OffsetIndex::open(dir.path(), 0, 4096, 17_000, CAP).unwrap();
        assert_eq!(index.entries(), expected);
        assert_eq!(index.capacity(), CAP);
        // 3000 bytes since entry 15 after message 17, so message 20 gets the next one.
        assert!(!index.on_append(17, 17_000, 1000).unwrap());
        assert!(!index.on_append(18, 18_000, 1000).unwrap());
        assert!(!index.on_append(19, 19_000, 1000).unwrap());
        assert!(index.on_append(20, 20_000, 1000).unwrap());
    }

    #[test]
    fn open_grows_capacity_to_fit_the_file() {
        let dir = tempfile::tempdir().unwrap();
        write_index(dir.path(), &[(1, 100), (2, 200), (3, 300)], &[]);
        let index = OffsetIndex::open(dir.path(), 0, 100, 1000, 1).unwrap();
        assert_eq!(index.len(), 3);
        assert_eq!(index.capacity(), 3);
    }

    #[test]
    fn create_refuses_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        OffsetIndex::create(dir.path(), 0, 4096, CAP).unwrap();
        let err = OffsetIndex::create(dir.path(), 0, 4096, CAP).unwrap_err();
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
        let err = OffsetIndex::open(dir.path(), 0, 4096, 10_000, CAP).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn open_rejects_unordered_entries() {
        let dir = tempfile::tempdir().unwrap();
        write_index(dir.path(), &[(5, 5000), (5, 6000)], &[]);
        let err = OffsetIndex::open(dir.path(), 0, 4096, 10_000, CAP).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn open_rejects_entry_past_segment_end() {
        let dir = tempfile::tempdir().unwrap();
        write_index(dir.path(), &[(5, 5000)], &[]);
        let err = OffsetIndex::open(dir.path(), 0, 4096, 5000, CAP).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn on_append_rejects_position_over_u32_and_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = OffsetIndex::create(dir.path(), 0, 0, CAP).unwrap();
        let err = index.on_append(1, u64::from(u32::MAX) + 1, 10).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(index.is_empty());
        assert_eq!(std::fs::metadata(index.path()).unwrap().len(), 0);
    }
}
