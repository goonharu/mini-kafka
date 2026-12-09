# Track 1: Broker & Storage
Owner: Aung Htin Kyaw · Reviewer: Hardik Vijay · Updated: 2026-12-07

Paths: `crates/storage`, `crates/broker`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M0 (contracts, together): decided and merged (#13, D1-D14)
M1 (segment files + offset index): built early against the storage draft, in review

## Done on main
- nothing yet (scaffold only)

## In progress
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
- nothing yet

## Blocked on / needs from others
- M0 contracts (wire messages, storage API, client API, etcd keys)
- Group answers to storage.md open questions, in particular: durability policy (Q1),
  `mk-storage` depending on `mk-protocol` for `assign_offsets` (Q2, Track 3), and what
  happens to a partition's log when its leader moves (Q4, Track 2 / etcd keys)
- `mk_protocol::assign_offsets` (Track 3, PR #4, not merged). Until it merges, `Log`
  takes an `OffsetStamper` and tests use a stand-in with the same checks; swap in the
  real one once #4 is on main.

## Contract change requests
- storage.md §11 (draft): `LogManager::open` takes `data_dir` as its own argument
  (`open(data_dir, config, stamper)`), not inside `LogConfig`. Owner decision
  2026-12-06. Update §11 (and drop `data_dir` from the §12 per-log table) when the
  contract goes from draft to decided after M0.
