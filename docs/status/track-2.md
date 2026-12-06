# Track 2: Coordination & Groups
Owner: Hardik Vijay · Reviewer: Arthur Pasomthong · Updated: 2026-12-06

Paths: `crates/client` (consumer + group modules), `apps/stats`, `apps/archiver`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M0 (contracts, together): draft up (`docs/contracts/etcd-keys.md`)

## Done on main
- nothing yet (scaffold only)

## In progress
- M0: etcd key layout + consumer API proposal, branch `docs/etcd-keys`

## Ready for other tracks to use
- nothing yet

## Blocked on / needs from others
- M0 contracts (wire messages, storage API, client API, etcd keys)

## Contract change requests
- `crates/client` `error.rs`: add `ClientError` variants `Etcd`, `NotOwner`,
  `RebalanceFailed`, `InvalidName` (etcd-keys.md §8). `Etcd` wraps
  `Arc<dyn Error + Send + Sync>` and exists in every build (not behind the `group`
  feature); `ClientError` becomes `#[non_exhaustive]`.
- `crates/client`: Cargo feature gating `etcd-client` vs a separate `mk-group` crate
  (etcd-keys.md §9, open question 1).
- `crates/protocol` / protocol.md (Track 3): add a CreateTopic API
  (`topic`, `partitions` → `error`) and its three error codes 17, 36, 37 (etcd-keys.md
  §4, answers protocol Q4). Drafted by Track 3 in protocol §11 on #3.
