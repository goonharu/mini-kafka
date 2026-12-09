# Track 1: Broker & Storage
Owner: Aung Htin Kyaw · Reviewer: Hardik Vijay · Updated: 2026-12-09

Paths: `crates/storage`, `crates/broker`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M0 (contracts, together): decided and merged (#13, D1-D14)
M1 (storage): merged (#8, #9, #10, #11)
M2 (broker): Metadata and CreateTopic merged (#14); Produce, Fetch, ListOffsets and
storage wiring in review (#19). Integration (PLAN §3) passed in Compose.
Stretch 2 (log reopen after restart): in review, stacked on #19 (`feat/storage-reopen`)

## Done on main
- Storage M1: #8 (contract draft `docs/contracts/storage.md`), #9 (segments, sparse
  index, `Log`, roll by size), #10 (`LogManager`, D9 topic names), #11 (notifier).
  - [x] segment files: `{base_offset:020}.log` naming, create/open, append, read by position
  - [x] sparse offset index: 8-byte `.index` entries every `index_interval_bytes`, lookup
  - [x] `Log`: append, read → `ReadSlice`, `LogEnd` snapshot (lock-free readers over a
    pre-allocated index buffer)
  - [x] segment roll by size (sealed segment fsynced at roll; `segment_ms` roll is M3)
  - [x] `LogManager`: one per broker, `data_dir/<topic>-<partition>/`, `get`,
    `get_or_create`, topic-name check in `validate_topic_name`, lowercase
    `[a-z0-9._-]`, 1-200 chars, not `.`/`..` (D9). Refuses an existing data dir until
    log reopen (stretch 2, `feat/storage-reopen`).
  - [x] new-data notifier: `Log::subscribe()` → `tokio::sync::watch::Receiver<i64>`
    holding the high watermark, for the broker's long-poll Fetch (§10).
- Broker (#14):
  - [x] settings (flags with env fallbacks) and `data_dir/broker.id` check
  - [x] etcd registration (D12): `/mk/brokers/<id>` on a 10 s lease, create-only, keep-alive
    every TTL/3, keeps serving and recovers in the background, lease revoked on
    SIGTERM/Ctrl-C. etcd tests are `#[ignore]` (need `ETCD_ENDPOINTS`).
  - [x] TCP accept loop on `mk_protocol::frame_codec()` (D1), one task per connection,
    answers in request order.
  - [x] etcd side of Metadata and CreateTopic (D11): live brokers and placements read at
    one revision (leader = placed broker if alive, else -1; missing topics left out);
    CreateTopic checks D9 name (17) and 1-128 partitions (37) before etcd, places
    round-robin over live brokers from a random start, one create-only transaction (36
    if the topic exists). Validation is `CreateTopicRequest::validate` from `mk-protocol`.
  - [x] request dispatch on `mk-protocol`: **Metadata** and **CreateTopic** served from
    etcd; unknown api_key/version or an undecodable request closes the connection (D1);
    an etcd failure during Metadata closes the connection (no error field to report it),
    during CreateTopic answers -1. Checked with `mk` from #7 against 3 local brokers:
    `mk create chat --partitions 6` (6 partitions round-robin, 36 on repeat), `mk topics`
    (leader `none` once a broker stops).

## In progress
- Storage on `feat/broker-storage` (#19):
  - [x] real offsets (D4): `Log::append` calls `mk_protocol::assign_offsets` directly
    and indexes from the byte ranges it returns (one parse per set). The
    `OffsetStamper` seam, `StampError` and `message_bounds` are gone;
    `StorageError::CorruptMessage` holds `mk_protocol::DecodeError` (error code 2).
    `LogManager::open(data_dir, config)` and `Log::create(dir, config)`. Test messages
    are built with `mk-protocol` (MAGIC = 1); reject tests use a bad CRC, magic 0 and a
    partial tail.
  - [x] durability (D8): `Log::append` writes the set, fsyncs the segment (`sync_data`),
    then publishes the high watermark and notifies, so a visible (and acked) message is
    on disk. After new `.log`/`.index` files the partition directory is fsynced, and at
    log creation also `data_dir` (for the new partition directory). No per-append index
    fsync (rebuildable, fsynced at roll). **A failed fsync fails the partition's log**:
    the append is rolled back, an error is logged with topic and partition, and every
    later append returns `Io` (broker: -1) until the broker restarts; reads keep working.
    Owner decision 2026-12-08.
- Broker on `feat/broker-storage` (#19):
  - [x] #14 review follow-ups: CreateTopic is validated once, in
    `Cluster::create_topic_with` before any etcd call (dispatch only maps the error);
    17 and 37 are matched by name and any other `validate` code is answered unchanged
    (`CreateTopicError::Rejected`), not as 37. The re-registration etcd test waits up
    to 30 s (flaked once at 8 s).
  - [x] ownership (D11), `partitions.rs`: an open log means "ours" (placement never
    changes), no etcd call; otherwise a D9-invalid name or negative partition is 3 at
    once, else the partition's etcd key decides: missing 3, another broker 6, etcd down
    -1, ours → `get_or_create` on the blocking pool. Race-safe: concurrent first
    requests get one `Log`, created once (tested, also through etcd).
  - [x] **Produce**: append (stamp, write, fsync, publish) on the blocking pool, awaited
    before answering, so the answer follows the fsync and each connection's answers stay
    in request order. Corrupt set 2 with nothing appended, message over 1 MiB 10,
    storage failure -1, empty set 0 with `base_offset` = high watermark. The broker
    opens `LogManager` on `data_dir` at startup (on #19 alone it refuses old partition
    logs; `feat/storage-reopen` reopens them).
  - [x] **Fetch** (D5): negative `max_bytes` closes the connection (warn log); negative
    `max_wait_ms`/`min_bytes` count as 0. Reads from `offset` (cut at `max_bytes`, at
    least one whole message, capped at 16 MiB minus 18 so the answer fits one frame) and
    long-polls on `Log::subscribe()` until the read holds `min_bytes` (capped at what a
    read can return) or `max_wait_ms` passes, then answers with what is there.
    `offset == high watermark` long-polls; only `< log start` or `> high watermark` is
    1, with the high watermark. Reads copy with `pread` (sendfile is stretch).
  - [x] **ListOffsets**: `-2` log start, `-1` high watermark, other `time` -1.
  - [x] End to end with the real binaries (2 brokers, etcd in Docker, `mk` from `main`):
    create, produce with keys, `mk offsets`, fetch, error 6 from the wrong broker, 1 past
    the end, long-poll woken by a produce (~1 s) and timing out (0.5 s).
  - [x] Compose smoke test with `main` merged in (2026-12-09): `down -v`, `up --build`,
    `chat` placed round-robin over 3 brokers, 12 keyed messages produced, live `mk
    consume` got all 12, `stats-1`/`stats-2` split partitions 3-5 / 0-2 and counted 2 +
    10 with lag 0; no broker warnings.
  - Known limit: a read stops at its segment's end, so right at a roll a fetch can hold
    fewer than `min_bytes` and waits out `max_wait_ms` (rare with 64 MiB segments).
- Log reopen after restart (PLAN §5 stretch 2) on `feat/storage-reopen`, stacked on #19.
  Owner decisions 2026-12-08:
  - [x] active-segment recovery (`recover.rs`): the **whole** active segment is scanned
    (size, complete body, CRC/magic/attributes via `assign_offsets`, offset = previous +
    1) and its `.index` rebuilt from the scan (never trusted: not fsynced per append).
    A torn tail is truncated and fsynced only if the first bad message is incomplete, or
    everything from it to the end is zero bytes (rule "a+"). Anything else is corruption.
  - [x] `Log::open` (crate-private): orphan `.index` files deleted, sealed segments
    trusted (fsynced at roll, D8) with their stored index, the active segment recovered,
    directory fsynced, log start / next offset / high watermark restored. A directory
    without segments starts fresh. A broken sealed segment fails the partition (no
    recovery beyond the active segment).
  - [x] `LogManager::open(data_dir, config)` reopens every `<topic>-<partition>` directory
    instead of refusing. One that fails is logged at error level and fails alone: `get`
    gives `None`, `get_or_create` gives `Io` (broker: -1), its files stay untouched.
  - [x] broker: partitions found in `data_dir` at startup are checked against etcd once
    on first use (ours serves, elsewhere 6, missing 3, etcd down -1 and retried); logs
    created later keep the cached rule. A failed partition answers -1, warn per request.
  - [x] Real binaries: `kill -9` of 2 brokers, then a torn half-message, a zero tail and a
    mid-segment CRC flip on three partitions; after restart the tails were cut, offsets
    continued, and the corrupted partition failed alone with its files unchanged.
- M3 follow-ups (noted, not fixed yet):
  - `find_message` does one 12-byte `pread` per message while scanning: read the whole
    scan window (index entry → target, ~`index_interval_bytes`) in one `pread`.
  - A sealed segment keeps its full pre-allocated index buffer (`segment_bytes /
    index_interval_bytes + 1` slots, 128 KiB by default): shrink it to the used length
    when the segment is sealed.

## Ready for other tracks to use
- **Broker settings** (on `main`; names are final). Each flag has an env var; a flag
  wins over its env var.

  | Env var | Flag | Default | Notes |
  |---|---|---|---|
  | `MK_BROKER_ID` | `--broker-id` | required | `i32`, 0 or more, unique per cluster |
  | `MK_BIND_ADDR` | `--bind-addr` | `127.0.0.1:9092` | `ip:port` to listen on; Compose: `0.0.0.0:9092` |
  | `MK_ADVERTISED_ADDR` | `--advertised-addr` | the bind address | `host:port` registered in etcd (D12); required with a `0.0.0.0` bind; never `0.0.0.0` |
  | `MK_ETCD_ENDPOINTS` | `--etcd-endpoints` | `127.0.0.1:2379` | comma-separated, e.g. `etcd:2379` |
  | `MK_DATA_DIR` | `--data-dir` | required | holds `broker.id` and partition logs; one per broker |
  | `RUST_LOG` | - | `info` | log level |

  A data dir remembers its broker id in `broker.id`; starting another id on it fails.
  Without log reopen (#19 alone), a restarted broker needs a fresh data dir and a fresh
  etcd. With `feat/storage-reopen`, a restart keeps its data, **as long as etcd keeps
  its placements too**: reopened partitions are checked against etcd, so after an etcd
  reset they answer 3 or 6 until the topic is placed the same way again. For Compose
  that means a volume for each broker's `/data` **and** for etcd, or neither.
- **Build note:** `etcd-client` needs `protoc` at build time. macOS: `brew install
  protobuf`; Docker build stage (Debian): `apt-get install -y protobuf-compiler`.
- **Broker answers Metadata and CreateTopic** (on `main`), and **Produce, Fetch and
  ListOffsets** (#19, not merged yet): errors 1, 2, 3, 6, 10 and -1 as above; clients
  refresh metadata on 3 and 6. Long-poll Fetch holds its connection for up to
  `max_wait_ms` (D5: one fetch connection per partition).
- **Shutdown:** the broker revokes its lease on SIGTERM (`docker stop`) or Ctrl-C, so its
  key goes at once; a killed broker's key goes within 10 s.

## Blocked on / needs from others
- #19 review and merge (Hardik). `feat/storage-reopen` is stacked on #19 until then.

## Contract change requests
- storage.md §11 (draft): `LogManager::open` takes `data_dir` as its own argument
  and no stamper (`open(data_dir, config)`), not inside `LogConfig`; `Log::append`
  calls `assign_offsets` itself (D4). Owner decisions 2026-12-06 and 2026-12-08.
  Update §11 (and drop `data_dir` from the §12 per-log table) when the contract goes
  from draft to decided after M0.
- Notes for storage.md when it goes to decided (PLAN §6), owner decisions 2026-12-08:
  - §6/D8: a failed fsync fails that partition's log until restart (appends `Io`, reads
    keep working); no per-append index fsync.
  - §9 (if stretch 2 merges): the whole active segment is scanned and its index rebuilt;
    a torn tail is an incomplete last message or an all-zero rest of the file (rule
    "a+"), anything else fails only that partition (-1, files untouched); sealed
    segments are trusted, not rebuilt; reopened partitions are checked against etcd
    once. No clean-shutdown marker.
  - §9: **a complete message that was written but not fsynced before a crash survives
    reopen even though it was never acked, so a retrying producer can create a
    duplicate (at-least-once, P3).**
