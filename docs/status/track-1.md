# Track 1: Broker & Storage
Owner: Aung Htin Kyaw · Reviewer: Hardik Vijay · Updated: 2026-12-08

Paths: `crates/storage`, `crates/broker`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M0 (contracts, together): decided and merged (#13, D1-D14)
M1 (storage): in review (#8 → #9 → #10/#11)
M2 (broker): started on branch `feat/broker-server`

## Done on main
- nothing yet (scaffold only)

## In progress
- Broker on `feat/broker-server` (from `main`):
  - [x] settings (flags with env fallbacks) and `data_dir/broker.id` check
  - [x] etcd registration (D12): `/mk/brokers/<id>` on a 10 s lease, create-only, keep-alive
    every TTL/3, keeps serving and recovers in the background, lease revoked on
    SIGTERM/Ctrl-C. etcd tests are `#[ignore]` (need `ETCD_ENDPOINTS`).
  - [x] TCP accept loop on `mk_protocol::frame_codec()` (D1), one task per connection,
    answers in request order. Draft PR #14.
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
  - [ ] **Produce, Fetch, ListOffsets answer error -1 (UNKNOWN)** for now (TODO in
    `dispatch.rs`), until storage (#9/#10/#11) is on `main`.
- Storage contract draft `docs/contracts/storage.md` on branch `docs/storage`: answers
  protocol.md open questions 1 (logical offsets), 2 (stored format = wire format) and,
  from the storage side, 6 (at least one whole message). Not yet reviewed by the group.
- M1 on branch `feat/storage-segments` (based on `docs/storage`), built against the
  draft before M0 is decided:
  - [x] segment files: `{base_offset:020}.log` naming, create/open, append, read by position
  - [x] sparse offset index: 8-byte `.index` entries every `index_interval_bytes`, lookup
  - [x] `Log`: append (offset-stamping seam), read → `ReadSlice`, `LogEnd` snapshot
    (lock-free readers over a pre-allocated index buffer)
  - [x] segment roll by size (sealed segment fsynced at roll; `segment_ms` roll is M3)
  - M1 complete on the branch; draft PR #9 into `docs/storage` (not to merge before M0
    and #8).
- `LogManager` on branch `feat/storage-log-manager` (stacked on `feat/storage-segments`):
  one per broker, `data_dir/<topic>-<partition>/`, `get`, `get_or_create`, topic-name
  check in `validate_topic_name`, now lowercase `[a-z0-9._-]`, 1-200 chars, not `.`/`..`
  (D9). `main` merged in. Refuses an existing data dir until crash recovery (M3).
- New-data notifier on branch `feat/storage-notify` (from `feat/storage-segments`):
  `Log::subscribe()` → `tokio::sync::watch::Receiver<i64>` holding the high watermark,
  for the broker's long-poll Fetch (§10).
- M3 follow-ups (noted, not fixed yet):
  - Produce parses every set twice (stamper, then `message_bounds`): once the real
    `assign_offsets` is in, have the stamper return the message bounds.
  - `find_message` does one 12-byte `pread` per message while scanning: read the whole
    scan window (index entry → target, ~`index_interval_bytes`) in one `pread`.
  - A sealed segment keeps its full pre-allocated index buffer (`segment_bytes /
    index_interval_bytes + 1` slots, 128 KiB by default): shrink it to the used length
    when the segment is sealed.

## Ready for other tracks to use
- **Broker settings** (on `feat/broker-server`, not merged yet; names are final). Each
  flag has an env var; a flag wins over its env var.

  | Env var | Flag | Default | Notes |
  |---|---|---|---|
  | `MK_BROKER_ID` | `--broker-id` | required | `i32`, 0 or more, unique per cluster |
  | `MK_BIND_ADDR` | `--bind-addr` | `127.0.0.1:9092` | `ip:port` to listen on; Compose: `0.0.0.0:9092` |
  | `MK_ADVERTISED_ADDR` | `--advertised-addr` | the bind address | `host:port` registered in etcd (D12); required with a `0.0.0.0` bind; never `0.0.0.0` |
  | `MK_ETCD_ENDPOINTS` | `--etcd-endpoints` | `127.0.0.1:2379` | comma-separated, e.g. `etcd:2379` |
  | `MK_DATA_DIR` | `--data-dir` | required | holds `broker.id` and partition logs; one per broker |
  | `RUST_LOG` | - | `info` | log level |

  A data dir remembers its broker id in `broker.id`; starting another id on it fails.
  Until log reopen (PLAN §5 stretch 2), a restarted broker needs a fresh data dir.
- **Build note:** `etcd-client` needs `protoc` at build time. macOS: `brew install
  protobuf`; Docker build stage (Debian): `apt-get install -y protobuf-compiler`.
- **Broker answers Metadata and CreateTopic** (on #14, not merged yet). Produce, Fetch
  and ListOffsets answer -1 until storage is wired in.
- **Shutdown:** the broker revokes its lease on SIGTERM (`docker stop`) or Ctrl-C, so its
  key goes at once; a killed broker's key goes within 10 s.

## Blocked on / needs from others
- `mk-storage` (#9/#10/#11, Hardik merging) for Produce, Fetch and ListOffsets.

## Contract change requests
- storage.md §11 (draft): `LogManager::open` takes `data_dir` as its own argument
  (`open(data_dir, config, stamper)`), not inside `LogConfig`. Owner decision
  2026-12-06. Update §11 (and drop `data_dir` from the §12 per-log table) when the
  contract goes from draft to decided after M0.
