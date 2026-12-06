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
- client contract draft, producer half (`docs/contracts/client.md`, branch `docs/client`);
  consumer and group sections are for Track 2 to add.
- producer in `crates/client/src/producer/` (branch `feat/client-producer`, not on main),
  built against that draft: batching, key-hash partitioning, at-least-once retries,
  tested end to end against a fake broker. Its connection, metadata and error types are
  private copies until the shared `conn.rs` / `metadata.rs` / `error.rs` are decided;
  `lib.rs` only declares the module.
- `mk` CLI (branch `feat/cli-commands`, not on main): `mk create` (`--partitions`,
  `--if-not-exists`), `mk produce` (stdin lines, `--key`, `--key-separator`,
  `--partition`, `-v`), `mk topics`, `mk offsets`; bootstrap from `-b` or `MK_BOOTSTRAP`.
  Tested end to end by running the binary against a fake broker.
  `mk consume` waits for Track 2's consumer.

## Ready for other tracks to use
- nothing yet

## Blocked on / needs from others
- M0 contracts (wire messages, storage API, client API, etcd keys)

## Contract change requests
- none
