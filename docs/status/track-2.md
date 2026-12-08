# Track 2: Coordination & Groups
Owner: Hardik Vijay · Reviewer: Arthur Pasomthong · Updated: 2026-12-08

Paths: `crates/client` (consumer + group modules), `apps/stats`, `apps/archiver`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M2/M3: consumer groups (D13). PR #15 (`feat/client-group`) open; the
`feat/client-rebalance` (#16) is open, stacked on #15; `feat/client-commit` builds on #16

## Done on main
- M0: etcd key layout + consumer API contract `docs/contracts/etcd-keys.md` (#12, draft;
  DECISIONS.md D7, D10, D13, D14 win where they differ)

## In progress
- Branch `feat/client-group` (PR #15):
  - `group` Cargo feature in `mk-client` (D7), off by default, gating only `group/`
    (`etcd-client`, `tokio`, `getrandom`)
  - range assignment `assign_range` as a pure function (D13, etcd-keys.md §6 step 3)
  - name checks (D9), consumer ids and member keys (etcd-keys.md §2, §5)
  - `Membership`: member key create-only on a 10 s lease, keep-alive every TTL/3,
    a "lease lost" signal, lease revoked on `close` (etcd-keys.md §5); etcd tests are
    `#[ignore]` and read `ETCD_ENDPOINTS`
  - temporary `group::GroupError` (`Etcd`, `InvalidName`; `RebalanceFailed` on
    `feat/client-rebalance`, `NotOwner` on `feat/client-commit`) standing in for the shared
    `ClientError`; swapped once #6 lands `error.rs` on `main`. At the swap, map a
    `getrandom` failure in `Membership::join` (now `Etcd`) to a fitting `ClientError` variant
  - Algorithm 1 step 1 (D13, etcd-keys.md §6): `GroupSnapshot::read` gets members
    and subscribed topics' partitions in one txn at revision R (partitions parsed and
    sorted numerically, malformed keys skipped); `GroupWatch::after` watches those
    prefixes from R+1 on one stream; a canceled watch (e.g. compaction) is an error
    so the caller re-reads; at most 127 subscribed topics per read (etcd
    `--max-txn-ops` 128)
  - `tracing` (optional, behind `group`) for warnings, e.g. each skipped malformed
    key; the app installs the subscriber (matches the broker on #14)
- Branch `feat/client-rebalance` (PR #16, stacked on #15):
  - owner and offset keys (etcd-keys.md §6, §7); `RebalanceFailed` added to the
    temporary `GroupError`
  - `GroupMember::rebalance`, Algorithm 1 steps 1–6 (D13, etcd-keys.md §6): read at R
    and watch from R+1; release this member's owner keys (lease-compared deletes, no
    commit); compute with `assign_range`; claim each partition create-only on the
    member lease; on conflict release, wait 100–500 ms and retry from the read (each
    round re-reads and watches again, so a member with a stale view catches up, #16
    review); after 10 failed
    rounds close (revoke the lease) and return `RebalanceFailed`; on success return
    the owned partitions with their committed offsets (`None` = never committed)
- Branch `feat/client-commit` (on top of `feat/client-rebalance`):
  - `NotOwner` added to the temporary `GroupError`
  - `GroupMember::commit`, guarded commits (D13, etcd-keys.md §7): one txn per call
    with a lease compare on each owner key and a put of each offset key (next offset
    to read, no lease); any failed compare, including a missing owner key, writes
    nothing and returns `NotOwner`; at most 128 partitions per call; `commit_entries`
    builds the (owner key, offset key, value) triples
- Next: rejoin after a lost lease, then the consumer fetch loop and assign mode (D14).

## Ready for other tracks to use
- nothing yet

## Blocked on / needs from others
- #6 (Track 3): shared `error.rs` / `conn.rs` / `metadata.rs` on `main`, for the
  `ClientError` swap and the consumer fetch loop (coded against client.md until then)

## Contract change requests
- `crates/client` `error.rs` (on #6): `ClientError` variants `Etcd`, `NotOwner`,
  `RebalanceFailed`, `InvalidName` (etcd-keys.md §8, D7). `Etcd` wraps
  `Arc<dyn Error + Send + Sync>` and exists in every build; `ClientError` is
  `#[non_exhaustive]`.
- Decided, no longer open: `group` Cargo feature (D7); CreateTopic API (D11).
