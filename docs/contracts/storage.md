# Contract: Storage API

Status: **decided (2026-12-10)** · Owner: Track 1 (Goon) · Decided by: whole group (T1).
Implements `docs/DECISIONS.md` D3 (§3), D4 (§4, §5), D5 (§7), D6 (§4), D8 (§6), D9 (§2)
and the log reopen of PLAN §5 stretch 2 (§9). Built in `crates/storage` (`mk-storage`):
#9, #10, #11, #19, #21. Where this file and DECISIONS.md differ, DECISIONS.md wins.
Builds on `docs/contracts/protocol.md`.

Every section gives the **chosen** design and the **rejected** alternative, with the idea
behind each. Items cut for the deadline (W6) are marked **cut**.

---

## 1. Scope

`mk-storage` is the broker's local, on-disk commit log, one log per topic-partition.
It has no networking, no etcd and no knowledge of placement, so it is tested on its own (W2).

| Provides | Does not provide |
|---|---|
| append a produced message set: check, stamp offsets, write, fsync (D4, D8) | sockets, framing, request decoding (broker / `mk-protocol`) |
| read a byte range by offset, ready to send (D5) | long-poll waiting (the broker, on §10's notifier) |
| log start / high watermark (ListOffsets) | which partitions this broker serves (the broker, from etcd, §9) |
| reopen every log after a restart (§9) | consumer groups and committed offsets (Track 2) |
| | retention, time-based roll (**cut**, W6) |

## 2. On-disk layout (D9)

```
<data_dir>/broker.id                                        the broker's id (broker, not storage)
<data_dir>/<topic>-<partition>/00000000000000000000.log     message bytes
                               00000000000000000000.index   sparse offset index
                               00000000000000004096.log     next segment ...
```

- One directory per topic-partition, split on the **last** `-` (topic names may contain
  `-`, partitions cannot). A segment is named by its **base offset**, zero-padded to 20
  digits so `ls` order is offset order (Kafka's layout).
- Topic names are checked by `validate_topic_name`: lowercase `[a-z0-9._-]`, 1 to 200
  characters (`MAX_TOPIC_NAME_LEN`), not `.` or `..` (D9), so `Chat`/`chat` cannot collide
  on a case-insensitive macOS disk. Partitions are 0 or more.
- Each broker has its own `data_dir` (several brokers can run on one machine).
- *Rejected:* nested `<topic>/<partition>/`: no name parsing, but two directory levels to
  scan and clean up.

## 3. Offset model (D3)

**Chosen: logical offsets.** An offset is the message's sequence number in its
partition: 0, 1, 2, … with no gaps. Finding the bytes needs an index (§5).

- Fetch `offset` = first message wanted. Produce `base_offset` = first offset it got.
- `high_watermark` = offset of the next message to be written. ListOffsets `-1` =
  `high_watermark`; `-2` = log start offset (the oldest segment's base offset; always 0
  while retention is cut).
- A committed offset is the **next offset to read**, so lag = `high_watermark -
  committed` in **messages** (what `apps/stats` prints).

*Rejected: byte offsets (Kafka paper, 2011).* No index needed, but offsets jump by message
size, lag cannot be counted in messages, and a wrong offset (not on a message boundary)
reads garbage that shows up as a CRC error instead of error 1.

## 4. Stored format and offset stamping (D4, D6)

**Chosen: stored format = wire format.** A `.log` file is exactly the message sets the
broker received, with real offsets written in, concatenated: no file header, no batch
header, no padding. Any byte range that starts on a message boundary is a valid
protocol `message_set`, so Fetch can send it unchanged (sendfile-ready, §7).

`Log::append`, all under the partition's writer lock (§10):

1. `mk_protocol::assign_offsets(set, next_offset)` checks every message (`size`, complete
   body, CRC32, magic = 1, attributes) **before** stamping any offset, so a bad set
   changes nothing (`CorruptMessage`, error 2). It then writes `next_offset, +1, …` into
   the `offset` fields (outside the CRC, so CRCs stay valid) and **returns each message's
   byte range** in the set. Storage indexes from those ranges: one parse per set.
2. Any message (its range, i.e. 12-byte header included) over `max_message_bytes`
   (1 MiB, D6) rejects the set (`MessageTooLarge`, error 10). Nothing is appended.
3. Roll if needed (§6), write, update the index, fsync, publish (§6).

- An empty set appends nothing and returns `count = 0`, `base_offset = high_watermark`.
- CRCs are checked **on produce** and **on reopen** (§9), never on fetch; consumers check
  them again end to end.
- `timestamp` is stored as the producer set it (CreateTime, D2).
- *Rejected:* the broker calling `assign_offsets` itself before `append`: storage would not
  depend on `mk-protocol`, but the broker would need its own lock around "read
  `next_offset`, stamp, append", the same lock in a worse place. *Rejected 2:* a storage
  format of our own (e.g. with batch headers): Fetch would have to re-encode.

## 5. Index (D4)

**Chosen: a sparse per-segment index plus an in-memory segment map.**

- In memory: the sealed segments in a `BTreeMap<base_offset, _>` plus the active one. The
  segment for an offset = the largest base offset ≤ it.
- Per segment `.index`: 8-byte entries `relative_offset:u32 position:u32` (big-endian), one
  each time `index_interval_bytes` (4 KiB) of log has been written since the last entry,
  taken from the byte ranges of §4. The active segment's entries live in a buffer
  pre-allocated for the whole segment (`segment_bytes / index_interval_bytes + 1` slots),
  so readers search it without a lock (§10).
- Lookup: binary-search for the largest entry ≤ target, then read 12-byte `offset,size`
  headers forward to the target: at most ~4 KiB is scanned per fetch. `u32` positions are
  why `segment_bytes` is at most 2 GiB.
- The index is **not fsynced per append** (it can be rebuilt from the `.log`); it is
  fsynced when its segment is sealed at a roll (§6).
- *Rejected: segment map only (the paper).* Finding a logical offset would mean scanning
  from the segment start, up to `segment_bytes` per fetch. *Rejected 2: dense index* (one
  entry per message): no scan, but 8 bytes for every message.

## 6. Append path and durability (D8)

**Chosen: fsync before ack.** `Log::append` writes the set into the active segment, fsyncs
it (`sync_data`), and only then publishes the new `high_watermark` and notifies waiters.
The broker runs `append` on the blocking pool and answers the Produce only after it
returns. So "visible" and "acked" both mean "on disk", and offsets never go backwards
after a crash. Cost: one fsync per Produce request (the producer batches).

- **New files and directories:** after creating a segment and its index (at log creation
  and at every roll) the partition directory is fsynced; at log creation also `data_dir`,
  which holds the new partition directory's entry.
- **Segment roll:** a new segment starts at `next_offset` when the next set would push the
  active one past `segment_bytes` (64 MiB). The sealed segment **and its index** are
  fsynced first, so every segment but the last can be trusted at reopen (§9). One set is
  never split across segments. Time-based roll (`segment_ms`) is **cut** (W6).
- **Any error rolls the append back** (segment truncated, index entries dropped); nothing
  is published. A roll that completed before the error stays; it changes no offsets.
- **A failed fsync fails that partition's log** (owner decision 2026-12-08). After one,
  the OS may have dropped the dirty pages while reporting later fsyncs as fine, so nothing
  more can be acked honestly. The append is rolled back, an error is logged with topic and
  partition, and every later append returns `Io` (broker: -1) until the broker restarts;
  reads keep working, since everything they can see was fsynced before it was published.
  Other partitions are not affected.
- *Rejected: fsync on a 1 s timer* (this draft's original proposal): a machine crash
  truncates the log, offsets are reused and a consumer can silently skip messages.
  *Rejected: expose only after flush* (the paper): still loses acked messages, and adds up
  to 1 s of chat latency.

## 7. Read path (D5)

`Log::read(offset, max_bytes)` finds the position via §5 and returns a **`ReadSlice`**: the
segment's file handle, a start position and a length. It copies nothing itself.

- `len = min(max_bytes, visible end of that segment - position)`. A read **never crosses
  a segment boundary**; the client's next fetch starts in the next segment.
- The cut at `max_bytes` can fall inside a message: the **partial tail** goes out as-is and
  the client drops it (D5).
- **At least one whole message** (KIP-74, D5): if the first message alone is bigger than
  `max_bytes`, `len` is extended to cover it (`LogConfig::min_one_message`, default on).
  Storage has already read its `size` while scanning (§5), so this is free. The response
  may then exceed `max_bytes`.
- Only bytes below `high_watermark` are returned; `high_watermark`, the segment map and the
  active segment's visible end come from **one snapshot** (§10).
- `offset == high_watermark` → an empty slice (the broker then long-polls).
  `offset < log start` or `> high_watermark` → `OffsetOutOfRange` (error 1).
- The broker caps `max_bytes` at 16 MiB minus the Fetch response prefix, so an answer fits
  one frame (D1), and closes the connection on a negative `max_bytes`.
- `ReadSlice::read_bytes()` copies the range with `pread`; that is what the broker uses.
  `sendfile` (Linux only) is stretch 3 and not built; `ReadSlice` already carries the file
  and range it needs.

## 8. Retention (**cut**, W6)

Not built for the deadline. Nothing is ever deleted, so the log start offset stays 0. The
draft's design, for later: delete whole sealed segments, oldest first, whose last write
(`.log` mtime) is older than `retention` (7 days), checked every 5 minutes; the active
segment is never deleted, and a time-based roll (`segment_ms`) lets quiet topics age out.

## 9. Reopen after a restart (PLAN §5 stretch 2, #21)

`LogManager::open(data_dir, config)` reopens every `<topic>-<partition>` directory in
`data_dir` (other entries are ignored). For each one, `Log::open`:

1. Lists `*.log` by base offset; deletes `.index` files without a `.log` (a crash during a
   roll). A directory without segments (a crash during creation) starts fresh at offset 0.
2. **Sealed segments** (all but the last) were fsynced with their index at roll (§6) and
   are **trusted**: opened with their stored index, which must be well-formed (whole 8-byte
   entries, strictly increasing, inside the segment, below the next segment's base).
   They are not rescanned or rebuilt.
3. **The active segment is scanned whole:** every message's `size` is in range, its body
   complete, its CRC / magic / attributes pass `assign_offsets`, and its `offset` =
   previous + 1. Its `.index` is **never trusted** (not fsynced per append) and is rebuilt
   from the scan.
4. **Torn tail, rule "a+"** (owner decision 2026-12-08). At the first message that fails a
   check, the rest of the file is a torn tail, truncated and fsynced, **only if**:
   - the message is **incomplete** (fewer than 12 header bytes left, or `12 + size` runs
     past the end of the file): an interrupted write always ends like this; or
   - **everything from there to the end is zero bytes**: an OS crash can leave an extended
     region unwritten, and a real message is never all zeros (`size = 0` is invalid).

   Anything else (a complete message with a bad CRC, size or offset, not followed only by
   zeros) is corruption of data that may have been acked: the open fails.
5. The directory is fsynced; log start (first base offset), next offset and
   `high_watermark` are restored from the scan.

**Per-partition failure.** A partition whose log fails to reopen (a broken sealed segment,
corruption before the active tail, a file that cannot be opened) is logged at error level
and fails **alone**: `get` gives `None`, `get_or_create` gives `Io` (broker: -1, a warn per
request) instead of creating a fresh log over it, and its files stay untouched. Every
other partition loads. `open` fails as a whole only for an invalid config or an unusable
`data_dir`.

**Placement check (broker).** etcd may have been reset since the logs were written, and a
topic created again with another placement. So the broker checks every partition found in
`data_dir` at startup against etcd **once**, on its first request: placed on this broker →
served and trusted from then on; elsewhere → 6; missing → 3; etcd down → -1 and checked
again on the next request. The files are never touched. A restart therefore keeps its data
only if etcd keeps its placements too (in Compose: volumes for each broker's `/data`
**and** for etcd, or neither).

**At-least-once (P3).** A complete message that was written but not yet fsynced when the
process died passes every check and **survives reopen, although it was never acked**. A
producer that retries the unacked request then stores it a second time: a duplicate,
which at-least-once allows. After a crash, acked messages are never lost or renumbered
(D8); media corruption is not covered (see the known limits).

**Known limits.**
1. Rule "a+" can't tell a torn write from a whole message whose `size` field was
   corrupted on disk so that it runs past EOF. Such a message, and any acked messages
   after it (at most ~1 MiB from the end), are cut, and their offsets are reused. This
   only happens with media corruption, never with a crash.
2. After an OS crash, a complete message whose pages were only partly written to disk (bad
   CRC, non-zero bytes after it) fails the partition, as it should. The manual fix: stop
   the broker, and either truncate the active `.log` at the logged position (losing the
   messages after it) or move the partition directory away. Then restart.

- *Rejected: a clean-shutdown marker* (Kafka): skips the scan after a clean stop but adds
  states; with 64 MiB segments the scan is short. *Rejected: truncate at any bad message:*
  could silently drop acked data after real corruption. *Rejected: rebuild every index:*
  sealed segments were fsynced at roll, so their index is as durable as their data.

## 10. Concurrency

- **One writer at a time per partition:** `append` and roll hold the partition's writer
  `Mutex` from stamping to publishing. Different partitions never block each other.
- **Published end snapshot:** the high watermark, log start, sealed-segment map, active
  segment, its visible end position and its index view are published **together** as one
  immutable `Arc<LogEnd>` in a `RwLock`, swapped **under the writer lock** after each
  append or roll. A reader clones the `Arc` once and works lock-free on it, so it never sees
  a new `high_watermark` with an old end position, a half-finished roll, or an index entry
  its snapshot does not cover.
- **New-data notifier:** `Log::subscribe()` returns a `tokio::sync::watch::Receiver<i64>`
  holding the high watermark, updated after each append that publishes messages, after the
  snapshot is swapped. The broker's long-poll Fetch awaits it. It keeps only the latest
  value (compare with your offset, never count wakeups); rolls, rejected and empty sets do
  not change it. `tokio::sync` needs no runtime, so storage tests run on plain threads.
- *Rejected: two atomics* (`end_position`, `high_watermark`): no `Arc` per append, but a
  reader can pair a newer position with an older watermark, and a roll changes three values.
  *Rejected: one writer task per partition (actor):* no locks and natural group commit,
  but a channel hop per append and an async `append`.

## 11. Rust API

**Chosen: a synchronous API** on `std::fs` (Unix: positional I/O via `FileExt`). The broker
calls `append` and `get_or_create` (they fsync) through `spawn_blocking`. *Rejected:* an
async API on `tokio::fs`: each call would hide a blocking hop anyway, and tests would need
a runtime.

```rust
pub struct LogManager { /* data_dir, config, (topic, partition) -> Arc<Log>, failed set */ }
impl LogManager {
    pub fn open(data_dir: &Path, config: LogConfig) -> Result<LogManager>; // reopens all (§9)
    pub fn data_dir(&self) -> &Path;
    pub fn config(&self) -> &LogConfig;
    pub fn get(&self, topic: &str, partition: i32) -> Option<Arc<Log>>;
    pub fn get_or_create(&self, topic: &str, partition: i32) -> Result<Arc<Log>>;
}
pub fn validate_topic_name(topic: &str) -> Result<()>;               // D9, §2
pub const MAX_TOPIC_NAME_LEN: usize = 200;

impl Log {                                       // Send + Sync, shared by Arc
    pub fn create(dir: &Path, config: LogConfig) -> Result<Log>;     // empty log at 0
    pub fn append(&self, message_set: &mut [u8]) -> Result<AppendInfo>; // §4, §6
    pub fn read(&self, offset: i64, max_bytes: u32) -> Result<ReadSlice>; // §7
    pub fn log_start_offset(&self) -> i64;       // ListOffsets -2
    pub fn high_watermark(&self) -> i64;         // ListOffsets -1
    pub fn subscribe(&self) -> watch::Receiver<i64>; // §10
    pub fn dir(&self) -> &Path;
    pub fn config(&self) -> &LogConfig;
}

pub struct AppendInfo { pub base_offset: i64, pub last_offset: i64, pub count: usize }

pub struct ReadSlice {
    pub file: Arc<File>,      // the segment
    pub position: u64,
    pub len: u32,             // 0 = nothing new
    pub high_watermark: i64,  // for the Fetch response
}
impl ReadSlice { pub fn read_bytes(&self) -> io::Result<Bytes>; }

pub enum StorageError {       // error_code() -> protocol error code
    OffsetOutOfRange { requested: i64, start: i64, end: i64 }, //  1
    CorruptMessage(mk_protocol::DecodeError),                   //  2
    MessageTooLarge { size: u64, max: u64 },                    // 10
    InvalidConfig(String),                                      // -1
    InvalidName(String),                                        // -1
    RecoveryNotSupported(String),  // Log::create on a dir with segments // -1
    Io(io::Error),            // incl. a failed log or partition (§6, §9) // -1
}
```

- `LogManager::open` takes `data_dir` as its own argument, not inside `LogConfig`, and no
  offset stamper: `append` calls `assign_offsets` itself (D4; owner decisions 2026-12-06
  and 2026-12-08). The draft's `apply_retention` and `flush_all` are gone (retention is
  cut, and fsync before ack leaves nothing to flush).
- Unknown topic/partition (3) and not-leader (6) are the broker's, from etcd, before it
  calls storage (§9).

## 12. Config (`LogConfig`, one per broker)

| Field | Default | Meaning |
|---|---|---|
| `segment_bytes` | 64 MiB | roll past this size; 1 B to 2 GiB |
| `index_interval_bytes` | 4 KiB | log bytes between two index entries (at most 2^20 entries per segment) |
| `max_message_bytes` | 1 MiB | largest message incl. its 12-byte header (D6, error 10) |
| `min_one_message` | `true` | a read returns at least one whole message (KIP-74, D5) |

`data_dir` is `LogManager::open`'s argument (the broker's `MK_DATA_DIR`). The broker uses
the defaults. **Cut** (W6): `segment_ms`, `retention`, `retention_check_interval`;
`flush_interval` is gone with D8.

## 13. Open questions from the draft, answered

1. **Durability:** fsync before ack (D8, §6).
2. **`mk-storage` depends on `mk-protocol`** for `assign_offsets` and `DecodeError`:
   agreed (D4); direction protocol ← storage ← broker.
3. **KIP-74:** adopted (D5); protocol.md §6 says a response may exceed `max_bytes`.
4. **Leadership moves without replication:** partitions are pinned and report
   `leader = -1` while their broker is down (D12); storage needs no `create_at(offset)`.
5. **One `max_message_bytes`:** yes, 1 MiB including the 12-byte header (D6).
6. **Topic name charset:** lowercase `[a-z0-9._-]`, 1 to 200 characters, not `.`/`..` (D9).
