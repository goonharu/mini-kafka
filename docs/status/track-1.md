# Track 1: Broker & Storage
Owner: Aung Htin Kyaw · Reviewer: Hardik Vijay · Updated: 2026-12-05

Paths: `crates/storage`, `crates/broker`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M0 (contracts, together): in progress

## Done on main
- nothing yet (scaffold only)

## In progress
- Storage contract draft `docs/contracts/storage.md` on branch `docs/storage`: answers
  protocol.md open questions 1 (logical offsets), 2 (stored format = wire format) and,
  from the storage side, 6 (at least one whole message). Not yet reviewed by the group.

## Ready for other tracks to use
- nothing yet

## Blocked on / needs from others
- M0 contracts (wire messages, storage API, client API, etcd keys)
- Group answers to storage.md open questions, in particular: durability policy (Q1),
  `mk-storage` depending on `mk-protocol` for `assign_offsets` (Q2, Track 3), and what
  happens to a partition's log when its leader moves (Q4, Track 2 / etcd keys)

## Contract change requests
- none
