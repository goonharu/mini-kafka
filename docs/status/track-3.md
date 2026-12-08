# Track 3: Producer, Chat & Deploy
Owner: Arthur Pasomthong · Reviewer: Aung Htin Kyaw · Updated: 2026-12-06

Paths: `crates/protocol`, `crates/client` (producer module), `crates/cli`, `apps/chat-tui`, `apps/gateway`, `web/`, `deploy/`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M0 done (D1–D14 on main). M1 protocol codec and producer, M2 `mk` CLI: in review.

## Done on main
- nothing yet (scaffold only)

## In progress
- protocol contract draft (`docs/contracts/protocol.md`, #3, branch `docs/protocol`).
  Still a draft: it says magic 0 and allows uppercase topic names. DECISIONS.md wins
  until it moves to decided on Wednesday (W6, PLAN §6).
- `mk-protocol` codec (#4, branch `feat/protocol-codec`): every contract section §1–11
  implemented and tested, including CreateTopic (D11), plus broker helpers
  `assign_offsets` (D4, returns each message's byte range), `FetchResponse::encode_frame_prefix`
  (sendfile path) and `CreateTopicRequest::validate` (CreateTopic checks).
  M0 code changes done: magic 1 (D2) and lowercase-only topic names (D9).
  Unknown versions close the connection and Metadata leaves out missing topics (D1).
- client contract draft, producer half (`docs/contracts/client.md`, #5, branch `docs/client`).
  On Wednesday Track 2's consumer API moves in from `etcd-keys.md` §8 and the draft
  moves to decided (PLAN §6).
- producer in `crates/client/src/producer/` (#6, branch `feat/client-producer`): batching,
  key-hash partitioning (CRC32 mod partition count, D7), at-least-once retries, tested
  end to end against a fake broker.
- shared client files on #6 (D7): `conn.rs` (`Connection`), `metadata.rs` (`Cluster`, with
  `broker_address` for one fetch connection per partition, D5) and `error.rs` (the one
  `ClientError`, `#[non_exhaustive]` and `Clone`, with Track 2's `Etcd`, `NotOwner`,
  `RebalanceFailed` and `InvalidName` from etcd-keys.md §8, and `ClientError::etcd(..)`).
  `ProducerError` is gone.
- `mk` CLI (#7, branch `feat/cli-commands`): `mk create` (`--partitions`,
  `--if-not-exists`; lowercase names, D9), `mk produce` (stdin lines, `--key`,
  `--key-separator`, `--partition`, `-v`), `mk topics`, `mk offsets`; bootstrap from `-b`
  or `MK_BOOTSTRAP`. Tested end to end by running the binary against a fake broker.
  `mk consume` (assign mode, D14) waits for Track 2's consumer (PLAN Tue).

## Ready for other tracks to use
- nothing yet. Once #3 and #4 merge (PLAN §4 steps 2–3): `mk-protocol`, including
  `assign_offsets` for storage and `CreateTopicRequest::validate` for the broker.
  Once #6 merges (step 8): the shared `Connection`, `Cluster` and `ClientError`, so
  Track 2 can swap `GroupError` for `ClientError`.

## Blocked on / needs from others
- #3 and #4: Goon's review and merge (PLAN Mon). Track 1's broker waits on #4.
- `mk consume`: Track 2's consumer in assign mode (D14, PLAN Tue).

## Contract change requests
- none
