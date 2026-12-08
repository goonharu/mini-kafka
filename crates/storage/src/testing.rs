//! Test helpers: real wire-format messages built with `mk-protocol` (D2,
//! magic 1), and the broken ones the reject path is tested with.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use mk_protocol::Message;
use mk_protocol::message::LOG_OVERHEAD;

/// Fixed CreateTime for test messages (D2: the producer sets it).
const TIMESTAMP: i64 = 1_765_000_000_000;

/// Byte position of `crc32` in a message: after `offset` and `size`.
const CRC_AT: usize = LOG_OVERHEAD;
/// Byte position of `magic`: right after the 4-byte `crc32`.
const MAGIC_AT: usize = CRC_AT + 4;

/// Encodes one message with offset 0, as a producer sends it.
pub fn encode_message(key: Option<&[u8]>, value: Option<&[u8]>) -> Vec<u8> {
    let message = Message {
        offset: 0,
        timestamp: TIMESTAMP,
        key: key.map(Bytes::copy_from_slice),
        value: value.map(Bytes::copy_from_slice),
    };
    let mut buf = Vec::with_capacity(message.encoded_len());
    message
        .encode(&mut buf)
        .expect("test messages are far below the i32 length limit");
    buf
}

/// Concatenates messages with the given values (null keys) into one set.
pub fn message_set(values: &[&[u8]]) -> Vec<u8> {
    values
        .iter()
        .flat_map(|v| encode_message(None, Some(v)))
        .collect()
}

/// Flips a bit in the last byte of `set` (inside the last message's value),
/// so that message's CRC no longer matches.
pub fn break_crc(set: &mut [u8]) {
    let last = set.len() - 1;
    set[last] ^= 1;
}

/// Sets the `magic` byte of the message starting at `at` to `magic` and
/// recomputes its CRC, so the magic is the only thing wrong with it.
pub fn set_magic(set: &mut [u8], at: usize, magic: u8) {
    let size = i32::from_be_bytes(set[at + 8..at + 12].try_into().unwrap()) as usize;
    let end = at + LOG_OVERHEAD + size;
    set[at + MAGIC_AT] = magic;
    let crc = crc32fast::hash(&set[at + MAGIC_AT..end]);
    set[at + CRC_AT..at + MAGIC_AT].copy_from_slice(&crc.to_be_bytes());
}

/// I/O failures a test can switch on in a `Log`. A real failed fsync can't
/// be provoked on a healthy disk.
#[derive(Debug, Default)]
pub struct Faults {
    /// Every segment fsync fails.
    pub sync: AtomicBool,
    /// Every rollback truncate fails (the in-memory state is still restored).
    pub truncate: AtomicBool,
}

impl Faults {
    /// `Err` if segment fsyncs are switched to fail.
    pub fn check_sync(&self) -> io::Result<()> {
        fail_if(&self.sync, "injected fsync failure")
    }

    /// `Err` if rollback truncates are switched to fail.
    pub fn check_truncate(&self) -> io::Result<()> {
        fail_if(&self.truncate, "injected truncate failure")
    }
}

fn fail_if(flag: &AtomicBool, msg: &str) -> io::Result<()> {
    if flag.load(Ordering::SeqCst) {
        return Err(io::Error::other(msg.to_owned()));
    }
    Ok(())
}

#[test]
fn helpers_build_what_assign_offsets_expects() {
    use mk_protocol::{DecodeError, assign_offsets};

    let mut ok = message_set(&[b"a", b"bb"]);
    assert_eq!(ok[MAGIC_AT], mk_protocol::message::MAGIC);
    assert_eq!(assign_offsets(&mut ok, 0).unwrap().len(), 2);

    let mut bad = message_set(&[b"a"]);
    break_crc(&mut bad);
    assert!(matches!(
        assign_offsets(&mut bad, 0),
        Err(DecodeError::CrcMismatch { .. })
    ));

    let mut old = message_set(&[b"a"]);
    set_magic(&mut old, 0, 0);
    assert_eq!(
        assign_offsets(&mut old, 0),
        Err(DecodeError::UnsupportedMagic(0))
    );
}
