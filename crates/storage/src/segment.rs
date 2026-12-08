//! One segment of a partition's log: a `.log` file named by its base offset
//! (storage contract §2).
//!
//! A segment only stores and returns raw bytes at byte positions. It knows
//! nothing about messages, offsets inside the file or the index: the `Log`
//! (built on top) decides what is written and where reads start.
//!
//! Writes and reads use positional I/O (`pwrite` / `pread` through
//! [`FileExt`]), so the file has no shared cursor and readers can hold the
//! same file handle as the writer without coordinating with it.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Extension of a segment's message file.
pub const LOG_EXTENSION: &str = "log";
/// Extension of a segment's sparse offset index file.
pub const INDEX_EXTENSION: &str = "index";

/// Number of digits in a segment file name (§2): `u64::MAX` has 20 digits, so
/// every non-negative `i64` fits and `ls` order equals offset order.
const NAME_DIGITS: usize = 20;

/// File name for the segment starting at `base_offset`, e.g.
/// `00000000000000004096.log`.
///
/// `base_offset` must be non-negative; logical offsets start at 0 (§3).
pub fn file_name(base_offset: i64, extension: &str) -> String {
    debug_assert!(base_offset >= 0, "negative base offset {base_offset}");
    format!("{base_offset:0width$}.{extension}", width = NAME_DIGITS)
}

/// Parses a segment file name back into its base offset.
///
/// Returns `None` unless the name is exactly 20 decimal digits, a dot and
/// `extension`, and the number fits in an `i64`. Anything else in a partition
/// directory is not a segment file.
pub fn parse_file_name(name: &str, extension: &str) -> Option<i64> {
    let (digits, ext) = name.split_once('.')?;
    if ext != extension || digits.len() != NAME_DIGITS {
        return None;
    }
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// A segment's `.log` file and the number of bytes written to it.
#[derive(Debug)]
pub struct Segment {
    base_offset: i64,
    path: PathBuf,
    file: Arc<File>,
    size: u64,
}

impl Segment {
    /// Creates a new, empty segment file in `dir`. Fails if it already exists,
    /// so an existing segment is never silently truncated.
    pub fn create(dir: &Path, base_offset: i64) -> io::Result<Segment> {
        let path = dir.join(file_name(base_offset, LOG_EXTENSION));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(Segment {
            base_offset,
            path,
            file: Arc::new(file),
            size: 0,
        })
    }

    /// Opens an existing segment file in `dir`; its size is the file's length.
    ///
    /// No content is checked here: validating a torn tail is crash recovery
    /// (§9, milestone M3).
    pub fn open(dir: &Path, base_offset: i64) -> io::Result<Segment> {
        let path = dir.join(file_name(base_offset, LOG_EXTENSION));
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        let size = file.metadata()?.len();
        Ok(Segment {
            base_offset,
            path,
            file: Arc::new(file),
            size,
        })
    }

    /// Offset of the first message in this segment.
    pub fn base_offset(&self) -> i64 {
        self.base_offset
    }

    /// Path of the `.log` file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Bytes written so far; also the position the next append lands at.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// A shared handle to the file, for readers (`pread`, later `sendfile`).
    /// It stays valid even after the segment is deleted (Unix unlink rules, §8).
    pub fn file(&self) -> Arc<File> {
        Arc::clone(&self.file)
    }

    /// Appends `bytes` at the end of the file and returns the position the
    /// first byte was written at.
    ///
    /// Data goes to the OS page cache; nothing is fsynced here (§6 durability
    /// policy is applied by the `Log`).
    ///
    /// If the write fails part-way, `size` is not advanced and the file is
    /// truncated back to it (best effort), so the file length keeps matching
    /// `size` and no partial bytes linger past the end. The write's error is
    /// returned either way; a failed truncate is ignored because the next
    /// append overwrites those bytes anyway.
    pub fn append(&mut self, bytes: &[u8]) -> io::Result<u64> {
        let position = self.size;
        if let Err(err) = self.file.write_all_at(bytes, position) {
            let _ = self.file.set_len(position);
            return Err(err);
        }
        self.size += bytes.len() as u64;
        Ok(position)
    }

    /// Flushes the file's data to disk (`fdatasync`; `F_FULLFSYNC` on macOS).
    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    /// Shrinks the segment back to `size` bytes, undoing appends past it.
    ///
    /// `size()` is set at once, even if the file truncate fails: the next
    /// append overwrites those bytes (same reasoning as in
    /// [`Segment::append`]). The truncate's result is returned so a caller
    /// that must know (a failed fsync, D8) can report it. Does nothing if
    /// `size` is not below the current size.
    pub fn truncate(&mut self, size: u64) -> io::Result<()> {
        if size < self.size {
            self.size = size;
            self.file.set_len(size)?;
        }
        Ok(())
    }

    /// Reads exactly `len` bytes starting at `position`.
    ///
    /// Fails with `UnexpectedEof` if the range goes past the end of the file.
    pub fn read_at(&self, position: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut buf = vec![0; len];
        self.file.read_exact_at(&mut buf, position)?;
        Ok(buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_name_is_zero_padded_to_20_digits() {
        assert_eq!(file_name(0, LOG_EXTENSION), "00000000000000000000.log");
        assert_eq!(
            file_name(4096, INDEX_EXTENSION),
            "00000000000000004096.index"
        );
        assert_eq!(
            file_name(i64::MAX, LOG_EXTENSION),
            "09223372036854775807.log"
        );
    }

    #[test]
    fn file_names_sort_in_offset_order() {
        let mut names: Vec<String> = [100, 9, 10_000, 0]
            .iter()
            .map(|&o| file_name(o, LOG_EXTENSION))
            .collect();
        names.sort();
        let offsets: Vec<i64> = names
            .iter()
            .map(|n| parse_file_name(n, LOG_EXTENSION).unwrap())
            .collect();
        assert_eq!(offsets, [0, 9, 100, 10_000]);
    }

    #[test]
    fn parse_round_trips() {
        for offset in [0, 1, 4096, i64::MAX] {
            let name = file_name(offset, LOG_EXTENSION);
            assert_eq!(parse_file_name(&name, LOG_EXTENSION), Some(offset));
        }
    }

    #[test]
    fn parse_rejects_non_segment_names() {
        for name in [
            "00000000000000000000.index", // other extension
            "0000000000000000000.log",    // 19 digits
            "000000000000000000000.log",  // 21 digits
            "0000000000000000000a.log",   // not a digit
            "+0000000000000000001.log",   // sign
            "99999999999999999999.log",   // > i64::MAX
            "00000000000000000000.log.tmp",
            "00000000000000000000",
            "",
        ] {
            assert_eq!(parse_file_name(name, LOG_EXTENSION), None, "{name}");
        }
    }

    #[test]
    fn create_append_and_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut seg = Segment::create(dir.path(), 42).unwrap();
        assert_eq!(seg.base_offset(), 42);
        assert_eq!(seg.size(), 0);
        assert!(seg.path().ends_with("00000000000000000042.log"));

        assert_eq!(seg.append(b"hello").unwrap(), 0);
        assert_eq!(seg.append(b", world").unwrap(), 5);
        assert_eq!(seg.size(), 12);
        assert_eq!(seg.read_at(0, 12).unwrap(), b"hello, world");
        assert_eq!(seg.read_at(7, 5).unwrap(), b"world");
    }

    #[test]
    fn create_refuses_to_overwrite_an_existing_segment() {
        let dir = tempfile::tempdir().unwrap();
        let mut seg = Segment::create(dir.path(), 0).unwrap();
        seg.append(b"keep me").unwrap();
        let err = Segment::create(dir.path(), 0).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(seg.read_at(0, 7).unwrap(), b"keep me");
    }

    #[test]
    fn open_continues_after_existing_bytes() {
        let dir = tempfile::tempdir().unwrap();
        Segment::create(dir.path(), 7)
            .unwrap()
            .append(b"abc")
            .unwrap();

        let mut seg = Segment::open(dir.path(), 7).unwrap();
        assert_eq!(seg.size(), 3);
        assert_eq!(seg.append(b"def").unwrap(), 3);
        assert_eq!(seg.read_at(0, 6).unwrap(), b"abcdef");
    }

    #[test]
    fn open_missing_segment_fails() {
        let dir = tempfile::tempdir().unwrap();
        let err = Segment::open(dir.path(), 0).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn truncate_undoes_an_append() {
        let dir = tempfile::tempdir().unwrap();
        let mut seg = Segment::create(dir.path(), 0).unwrap();
        seg.append(b"keep").unwrap();
        seg.append(b"drop").unwrap();
        seg.truncate(4).unwrap();
        assert_eq!(seg.size(), 4);
        assert_eq!(std::fs::metadata(seg.path()).unwrap().len(), 4);
        assert_eq!(seg.append(b"next").unwrap(), 4);
        assert_eq!(seg.read_at(0, 8).unwrap(), b"keepnext");
        seg.truncate(100).unwrap(); // not below the size: no-op
        assert_eq!(seg.size(), 8);
    }

    #[test]
    fn read_past_end_fails() {
        let dir = tempfile::tempdir().unwrap();
        let mut seg = Segment::create(dir.path(), 0).unwrap();
        seg.append(b"abc").unwrap();
        let err = seg.read_at(1, 5).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn shared_file_handle_sees_appended_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let mut seg = Segment::create(dir.path(), 0).unwrap();
        let reader = seg.file();
        seg.append(b"later").unwrap();
        let mut buf = [0; 5];
        reader.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"later");
    }
}
