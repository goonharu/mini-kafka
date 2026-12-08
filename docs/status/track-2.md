# Track 2: Coordination & Groups
Owner: Hardik Vijay · Reviewer: Arthur Pasomthong · Updated: 2026-12-08

Paths: `crates/client` (consumer + group modules), `apps/stats`, `apps/archiver`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M4: `apps/stats` (PLAN §1 demo steps 3–4) on `feat/stats-app`. Consumer groups (D13)
are on main (#15, #16, #17).

## Done on main
- W6 / PLAN §6: etcd key layout contract `docs/contracts/etcd-keys.md` is **decided**
  (matches D7, D9–D14; was the #12 draft). Its §8 (consumer API) moves into client.md.
- Consumer groups in `mk-client` `group/` (#15, #16, #17), behind the `group` feature
  (D7; gates `etcd-client`, `getrandom`, `tracing`):
  - `Membership`: member key create-only on a 10 s lease, keep-alive every TTL/3, a
    "lease lost" signal, lease revoked on `close` (etcd-keys.md §5)
  - `GroupSnapshot::read` (members and partitions at one revision R) and
    `GroupWatch::after` (from R+1); range assignment `assign_range` (etcd-keys.md §6)
  - `GroupMember::rebalance`, Algorithm 1 (D13): every round re-reads at R and watches
    from R+1, releases this member's owner keys, claims create-only on the member
    lease, backs off 100–500 ms on a conflict; after 10 rounds closes and returns
    `RebalanceFailed`; returns owned partitions with committed offsets
  - `GroupMember::commit`: guarded commits, one txn with a lease compare per owner key
    (etcd-keys.md §7); `NotOwner` writes nothing
  - temporary `group::GroupError` (`Etcd`, `InvalidName`, `RebalanceFailed`,
    `NotOwner`), to be swapped for the shared `ClientError` (now on main with #6)

## In progress
- Branch `feat/stats-app`: `mk-stats` binary (`apps/stats`), a group member (D13):
  - config from env: `MK_BOOTSTRAP` (default `localhost:9092`), `MK_ETCD_ENDPOINTS`
    (default `localhost:2379`), `MK_GROUP` (`stats`), `MK_TOPICS` (`chat`),
    `STATS_INTERVAL_SECS` (5)
  - one reader per owned partition on its own connection (D5), adapted from `mk
    consume`'s reader (#20): starts at the committed offset, or the earliest offset
    when none (D14, etcd-keys.md §8); offset out of range resets to the earliest (D8)
  - counts messages per room (the key), prints counts and per-partition lag (high
    watermark − next offset, D3) every interval, then commits the moved offsets
  - on a watch event: commit, stop readers, rebalance; on `NotOwner`: rebalance; on a
    lost lease: join again with a new consumer id; on Ctrl-C/SIGTERM: commit and close
    (lease revoked, so the others rebalance at once)
  - tests: unit (config, tally), reader against a fake broker, group loop against
    etcd + fake broker (`#[ignore]`)
- Next: `GroupError` → `ClientError` swap (asks first), rejoin inside `mk-client`
  (parked).

## Ready for other tracks to use
- `mk-client` `group::GroupMember` (join, rebalance, commit, close), on main.
- `mk-stats` (once `feat/stats-app` merges): binary `mk-stats`, configured only by the
  env variables above. For Compose: `MK_BOOTSTRAP=broker-1:9092,broker-2:9092,broker-3:9092`,
  `MK_ETCD_ENDPOINTS=etcd:2379`. Build with `-p mk-stats`.

## Blocked on / needs from others
- Demo steps 3–4 in Compose: the broker's Produce/Fetch/ListOffsets (#19, Track 1) on
  main, and a `mk-stats` service in `deploy/` (Track 3).

## Contract change requests
- none open. Decided: `group` Cargo feature (D7); CreateTopic API (D11); the
  `ClientError` group variants (on main with #6).
