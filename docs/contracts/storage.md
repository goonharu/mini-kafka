# Contract: Storage API (proposal)

Status: **draft for M0**, not decided · Owner: Track 1 (Goon) · Decided by: whole group (T1).
Once agreed, each choice below becomes a D# in `docs/DECISIONS.md` and is implemented in
`crates/storage` (`mk-storage`). Builds on `docs/contracts/protocol.md`.

Every section gives the **proposed** choice and one **alternative**, with the idea behind it.

---

## 1. Scope

`mk-storage` is the broker's local, on-disk commit log, one log per topic-partition.
It has no networking, no etcd and no knowledge of leaders, so it can be tested on its own (W2).

| Provides | Does not provide |
|---|---|
| append a produced message set, assign offsets, check CRCs | sockets, framing, request decoding (broker / `mk-protocol`) |
| read a byte range by offset, ready for `sendfile` | long-poll waiting (the broker, using §10's notifier) |
| earliest / latest offset (ListOffsets) | which partitions this broker leads (etcd, Track 2) |
| time-based retention, crash recovery | consumer groups and committed offsets (Track 2) |

## 2. On-disk layout

```
<data_dir>/<topic>-<partition>/00000000000000000000.log    message bytes
                               00000000000000000000.index  sparse offset index
                               00000000000000004096.log    next segment ...
```

- One directory per topic-partition, split on the **last** `-` (topic names may contain
  `-`, partitions cannot). A segment is named by its **base offset** (its first
  offset), zero-padded to 20 digits so `ls` order is offset order (Kafka's layout).
- Each broker has its own `data_dir` (several brokers can run on one machine under Compose).
- *Alt:* nested `<topic>/<partition>/`: no name parsing, but two directory levels to scan
  and clean up.

## 3. Offset model (protocol open question 1)

**Proposed: logical offsets.** An offset is the message's sequence number in its
partition: 0, 1, 2, ... with no gaps. Finding the bytes needs an index (§5).

- Fetch `offset` = first message wanted. `base_offset` = first offset of a Produce.
- `high_watermark` = offset of the next message to be written = message count since
  offset 0. ListOffsets latest = `high_watermark`; earliest = base offset of the oldest
  segment still on disk (it moves up when retention deletes segments).
- A consumer's **committed offset = the next offset to read** (Kafka convention), so it
  resumes with Fetch(committed) and lag = `high_watermark - committed` in **messages**.
  The stats service can report this directly. (Assumed for Track 2's consumer section.)
- The protocol §6 partial-tail rule ("next fetch from last whole message's offset + 1")
  works as written. Arthur's `assign_offsets(set, base)` already numbers messages this way.

*Alt: byte offsets (Kafka paper, 2011).* An offset is the message's byte position in the
partition's whole log; the next message's offset is `offset + 12 + size`.
- No index: the broker finds the segment by binary search on segment base offsets and
  seeks to `offset - base`. Simpler storage, cheaper fetches.
- `high_watermark` = total bytes ever written; ListOffsets earliest/latest are byte positions.
- The message's `offset` field becomes redundant, and offsets jump by message size, so
  the client must compute `offset + 12 + size` instead of `+ 1`.
- Committed offsets and lag are in **bytes**; "how many messages behind" cannot be
  computed without reading the log.
- A wrong offset (not a message boundary) is hard to detect, and reading from it returns
  garbage, which shows up as a CRC error at the client instead of error 1.

## 4. Stored format (protocol open question 2)

**Proposed: stored format = wire format.** A `.log` file is exactly the message sets
the broker received, with real offsets written in, concatenated. There is no file
header, no per-batch header and no padding. Any byte range that starts on a message
boundary is a valid protocol `message_set`, so Fetch can `sendfile` it unchanged.

Produce path, all inside `Log::append` under the partition's writer lock (§10):

1. Reject the set if any message is larger than `max_message_bytes` (error 10).
2. Call `mk_protocol::assign_offsets(set, next_offset)`. It checks every message's
   `size`, `magic` and CRC **before** writing any offset, so a bad set changes nothing
   (error 2). Then it writes `next_offset, next_offset+1, ...` into the `offset` fields.
   Offsets sit outside the CRC, so CRCs stay valid.
3. Write the bytes to the active segment, update the index, advance `high_watermark`.

- Storage assigns offsets because only the writer knows `next_offset`; doing it under the
  same lock as the write keeps offsets dense even with several producers per partition.
- CRCs are checked **once on produce** and again **on recovery** (§8), never on fetch
  (sendfile never touches the bytes). Consumers check them again end to end.
- `timestamp` is stored as the producer set it (CreateTime, client.md §9).
- *Alt:* the broker calls `assign_offsets` itself, then `append`: storage would not depend
  on `mk-protocol`, but the broker would need its own lock around "read `next_offset`,
  stamp, append", which is the same lock in a worse place. *Alt 2:* storage has its own
  stored format (e.g. with a batch header): Fetch must re-encode, so no sendfile.

## 5. Index

**Proposed: sparse per-segment index + in-memory segment map.**

- In memory: `BTreeMap<base_offset, Segment>`. Find the segment = largest base ≤ offset.
- Per segment `.index`: 8-byte entries `relative_offset:u32  position:u32`, one entry
  each time `index_interval_bytes` (4 KiB) of log has been written since the last entry.
  Kept in memory as a sorted `Vec`, appended to the file as it grows.
- Lookup: binary-search the entries for the largest offset ≤ target, seek there, then
  read 12-byte `offset,size` headers forward until the target offset. At most ~4 KiB is
  scanned per fetch. `u32` positions cap a segment at 4 GiB (`segment_bytes` ≤ 2 GiB).
- *Alt: segment map only (the paper's design).* Without an index, a logical offset can
  only be found by scanning the segment from its start: up to `segment_bytes` per fetch.
  This works only with byte offsets (§3 alt). *Alt 2: dense index* (one entry per
  message): no scan, but 8 bytes for every message.

## 6. Append path and durability

- `append` writes with plain `write()` into the OS page cache, then updates
  `high_watermark`. **A message is visible to Fetch as soon as `append` returns**, and the
  broker acks the Produce at that moment.
- **Flush policy:** `fsync` every `flush_interval` (1 s), when a segment is rolled, and on
  clean shutdown. A broker *process* crash loses nothing (the page cache survives); a
  machine crash or power loss can lose up to ~1 s of acked messages.
- **Segment roll:** start a new segment when the next set would push the active one past
  `segment_bytes` (64 MiB), or when it is older than `segment_ms` (24 h). The time-based
  roll lets retention delete data from quiet topics. One set is never split across segments.
- *Alt A: fsync before ack:* no acked message is ever lost, but every Produce waits
  for the disk (≈1–10 ms; batching amortises it).
  *Alt B: expose after flush (Kafka paper):* consumers only see flushed data, so they
  never read a message that a crash might take back; costs up to `flush_interval` of
  extra end-to-end latency in the chat.

## 7. Read path

`read(offset, max_bytes)` finds the position via §5 and returns a **`ReadSlice`**: an
open segment file handle, a start position and a length. It does not copy data.

- `len = min(max_bytes, visible end of that segment - position)`. A read **never crosses
  a segment boundary**; at a segment end it returns less and the client's next fetch
  starts in the next segment (Kafka does the same).
- The cut at `max_bytes` can fall inside a message: the **partial tail** goes out as-is,
  per protocol §6. Only bytes below `high_watermark` are ever returned, so a reader never
  sees a half-appended set. The read takes `high_watermark` and the active segment's
  visible end position from **one snapshot** (§10), never as two separate loads.
- `offset == high_watermark` → empty slice (the broker then long-polls).
  `offset < log_start_offset` or `> high_watermark` → `OffsetOutOfRange` (error 1).
- **Protocol open question 6, proposed (b), "at least one whole message" (KIP-74):** if
  the first message alone is bigger than `max_bytes`, storage extends `len` to cover it.
  Storage has already read that message's `size` while scanning (§5), so this costs nothing.
  The response may then exceed `max_bytes`, but never `max_message_bytes` + headers.
  *Alt (a):* return the cut; the client sees zero whole messages and retries bigger.
- Before sendfile (M2), `ReadSlice::read_bytes()` copies the range into `Bytes` with `pread`.
- **sendfile is not portable.** Phase 2 (P5) runs on macOS laptops, where `sendfile` has
  a different signature from Linux (macOS: `sendfile(file_fd, socket_fd, offset, &len,
  hdtr, flags)`, length in/out; Linux: `sendfile(out_fd, in_fd, &offset, count)`). The
  broker (M3) needs both under `cfg(target_os)` (e.g. via `nix`) or a `pread` + write copy
  fallback, and Fetch must be tested on macOS as well as in the Linux containers.
  `ReadSlice` stays the same on both.

## 8. Retention

- The broker calls `apply_retention(now)` every `retention_check_interval` (5 min).
  It deletes **whole segments, oldest first**, whose newest data is older than
  `retention` (7 days). The active segment is never deleted (§6 rolls it after `segment_ms`).
- Segment age = the `.log` file's **mtime** (last write).
- Deletion removes the segment from the in-memory map first, then unlinks both files. A
  fetch already holding its `Arc<File>` keeps reading safely (on Unix, an unlinked file
  lives until its last handle closes).
- A consumer whose committed offset is now below the earliest offset gets error 1 and
  applies its reset policy (Track 2).
- *Alt:* age = largest message `timestamp` in the segment (Kafka ≥ 0.10): survives file
  copies, but trusts producer clocks (CreateTime). *Alt 2:* size-based
  (`retention_bytes`): bounds disk use, but chat history then depends on traffic.

## 9. Crash recovery

At startup `LogManager::open` scans `data_dir`; for each partition:

1. List `*.log`, sort by base offset. Delete `.index` files with no `.log`.
2. **Older segments** were fsynced at roll, so they are trusted. Their index is loaded;
   it is rebuilt from the log if missing or not a multiple of 8 bytes.
3. **The last segment** is scanned from its start: read `offset,size`, check
   that `size` is in range, that the body is complete, that the CRC matches and that
   `offset` = previous + 1. At the first failure, **truncate the file** there (torn tail)
   and **rebuild its index** from the scan.
4. `high_watermark` = last good offset + 1 (the base offset if the segment is empty).
   An empty directory gets segment `0`.

- *Alt:* a clean-shutdown marker file (Kafka): skip the scan after a clean stop, and
  rescan **all** segments after an unclean one. Faster restarts, stronger checks, more states.

## 10. Concurrency

- **One writer at a time per partition:** `append`, roll and retention take the
  partition's `Mutex`. Different partitions never block each other.
- **Published end snapshot:** `high_watermark`, the active segment and that segment's
  visible end position are published **together** as one immutable
  `Arc<LogEnd { high_watermark, active: Arc<Segment>, end_position }>`. The writer builds
  a new `LogEnd` after each write or roll and swaps it in **under the writer lock**
  (`RwLock<Arc<LogEnd>>` or `arc-swap`). A reader loads the `Arc` once, so it never sees
  a new `high_watermark` with an old end position, or the reverse, and never sees a
  half-finished roll.
  *Alt:* two atomics, with the writer storing `end_position` before `high_watermark`
  (`Release`) and readers loading `high_watermark` first (`Acquire`). This avoids an `Arc`
  per append, but a reader can still load a newer position than its `high_watermark`,
  and a roll changes three values at once, so the snapshot is simpler to reason about.
- Readers do not take the writer lock for data: they load the snapshot and the segment
  map (behind an `RwLock`, held only to clone an `Arc<Segment>`), then `pread` /
  `sendfile` without any lock.
- **New-data notifier:** `subscribe()` returns a `tokio::sync::watch::Receiver<i64>` that
  changes on every `high_watermark` advance. The broker's long-poll Fetch awaits it
  instead of polling. (`tokio::sync` works without a runtime, so storage stays testable.)
- *Alt:* one writer task per partition fed by an `mpsc` channel (actor): no locks and
  natural group commit (one fsync for several queued appends), but an extra task and
  channel hop per append, and `append` becomes async.

## 11. Rust API sketch

**Proposed: a synchronous API** (`std::fs`). The broker calls it from `spawn_blocking`.
File I/O in tokio goes through a blocking thread anyway, and a sync crate is simpler to test.
*Alt:* async API on `tokio::fs`: no `spawn_blocking` in the broker, but each call hides
one inside it and storage tests need a runtime.

```rust
pub struct LogManager { /* data_dir, config, map (topic, partition) -> Arc<Log> */ }
impl LogManager {
    pub fn open(config: LogConfig) -> Result<LogManager>;            // recovers every log (§9)
    pub fn get(&self, topic: &str, partition: i32) -> Option<Arc<Log>>;
    pub fn get_or_create(&self, topic: &str, partition: i32) -> Result<Arc<Log>>;
    pub fn apply_retention(&self, now: SystemTime) -> Result<()>;  // §8
    pub fn flush_all(&self) -> Result<()>;                           // timer + shutdown
}

impl Log {                                                           // Send + Sync, shared by Arc
    pub fn append(&self, message_set: &mut [u8]) -> Result<AppendInfo>;
    pub fn read(&self, offset: i64, max_bytes: u32) -> Result<ReadSlice>;
    pub fn log_start_offset(&self) -> i64;                           // ListOffsets -2
    pub fn high_watermark(&self) -> i64;                             // ListOffsets -1
    pub fn subscribe(&self) -> watch::Receiver<i64>;
}

pub struct AppendInfo { pub base_offset: i64, pub last_offset: i64, pub count: usize }

pub struct ReadSlice {
    pub file: Arc<File>,      // the segment; raw fd for sendfile(fd, position, len)
    pub position: u64,
    pub len: u32,             // 0 = nothing new
    pub high_watermark: i64,  // for the Fetch response
}
impl ReadSlice { pub fn read_bytes(&self) -> io::Result<Bytes>; }

pub enum StorageError {       // -> protocol error code
    OffsetOutOfRange { requested: i64, start: i64, end: i64 },   // 1
    CorruptMessage(mk_protocol::DecodeError),                       // 2
    MessageTooLarge { size: usize, max: usize },                    // 10
    InvalidName(String),      // topic not usable as a directory name // -1
    Io(io::Error),                                                  // -1
}
```

Unknown topic/partition (error 3) and not-leader (error 6) are decided by the broker from
etcd before it calls storage.

## 12. Config

| Field | Default | Meaning |
|---|---|---|
| `data_dir` | `./data` | root of this broker's logs |
| `segment_bytes` | 64 MiB | roll the active segment past this size (max 2 GiB) |
| `segment_ms` | 24 h | roll the active segment once it is this old |
| `index_interval_bytes` | 4 KiB | log bytes between two index entries |
| `flush_interval` | 1 s | `fsync` period for the active segment |
| `retention` | 7 days | delete segments whose last write is older |
| `retention_check_interval` | 5 min | how often the broker runs retention |
| `max_message_bytes` | 1 MiB | largest single message (error 10) |

## 13. Open questions

1. **Durability** (§6): fsync timer (proposed) vs fsync before ack vs expose only after flush.
   Group call: it defines what "acked" means for at-least-once (P3).
2. **`mk-storage` depends on `mk-protocol`** (§4) for `assign_offsets` and `DecodeError`.
   Fine for Track 3? Dependency direction: protocol ← storage ← broker.
3. **KIP-74** (§7): if adopted, protocol.md §6 must say a response may exceed `max_bytes`.
4. **Leadership moves without replication.** If a partition's leader moves to another
   broker, the data stays on the old broker's disk. Options: a) partitions are pinned
   and unavailable while their broker is down; b) the new leader starts an empty log at
   the old `high_watermark` (stored in etcd), so offsets never go backwards, but history
   is lost; c) start at 0, and every committed offset becomes out of range.
   Needs Track 2 (etcd keys). Storage would need `create_at(offset)` for (b).
5. **One `max_message_bytes`** shared by broker, storage and producer (client.md open question 4).
6. **Topic name charset** (for directory names): e.g. `[A-Za-z0-9._-]`, max 200 chars,
   checked where topics are created (`etcd-keys.md`).
