# Track 3: Producer, Chat & Deploy
Owner: Arthur Pasomthong · Reviewer: Aung Htin Kyaw · Updated: 2026-12-06

Paths: `crates/protocol`, `crates/client` (producer module), `crates/cli`, `apps/chat-tui`, `apps/gateway`, `web/`, `deploy/`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M0 (contracts, together): in progress

## Done on main
- nothing yet (scaffold only)

## In progress
- protocol contract draft (`docs/contracts/protocol.md`, branch `docs/protocol`)
- `mk-protocol` codec, built against the draft before any D# (branch `feat/protocol-codec`,
  not on main): every section §1–11 implemented and tested, including CreateTopic (§11,
  Track 2's request in etcd-keys.md §4), plus broker helpers `assign_offsets` (produce
  path), `FetchResponse::encode_frame_prefix` (sendfile path) and
  `CreateTopicRequest::validate` (CreateTopic checks).
  Where code needed an answer to an open question it takes the draft's proposal:
  Q8 unknown versions close the connection; Q9 missing topics are left out of Metadata.
  Waiting on the group's D#s before it can merge.

## Ready for other tracks to use
- nothing yet

## Blocked on / needs from others
- M0 contracts (wire messages, storage API, client API, etcd keys)

## Contract change requests
- none
