# Track 3: Producer, Chat & Deploy
Owner: Arthur Pasomthong · Reviewer: Aung Htin Kyaw · Updated: 2026-12-08

Paths: `crates/protocol`, `crates/client` (producer module), `crates/cli`, `apps/chat-tui`, `apps/gateway`, `web/`, `deploy/`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M1 protocol codec and producer, M2 `mk` CLI: on main. M3 Docker Compose: in review (#18).

## Done on main
- protocol contract draft (`docs/contracts/protocol.md`, #3). Still a draft: it says
  magic 0 and allows uppercase topic names. DECISIONS.md wins until it moves to decided
  on Wednesday (W6, PLAN §6).
- `mk-protocol` codec (#4): every contract section §1–11, including CreateTopic (D11),
  plus broker helpers `assign_offsets` (D4, returns each message's byte range),
  `FetchResponse::encode_frame_prefix` (sendfile path) and `CreateTopicRequest::validate`.
  Magic 1 (D2), lowercase-only topic names (D9), unknown versions close the connection
  and Metadata leaves out missing topics (D1).
- client contract draft, producer half (`docs/contracts/client.md`, #5). On Wednesday
  Track 2's consumer API moves in from `etcd-keys.md` §8 and it moves to decided.
- producer in `crates/client/src/producer/` (#6): batching, key-hash partitioning (CRC32
  mod partition count, D7), at-least-once retries, `max_message_bytes` (D6).
- shared client files (#6, D7): `conn.rs` (`Connection`), `metadata.rs` (`Cluster`, with
  `broker_address` for one fetch connection per partition, D5) and `error.rs` (the one
  `ClientError` with Track 2's `Etcd`, `NotOwner`, `RebalanceFailed`, `InvalidName`).
  `tokio` is a normal `mk-client` dependency; the `group` feature gates only
  `etcd-client`, `getrandom` and `tracing`.
- `mk` CLI (#7): `mk create` (`--partitions`, `--if-not-exists`), `mk produce` (stdin
  lines, `--key`, `--key-separator`, `--partition`, `-v`), `mk topics`, `mk offsets`;
  bootstrap from `-b` or `MK_BOOTSTRAP`.

## In progress
- Docker Compose (#18, branch `feat/deploy-compose`; P5 Phase 1, W6): `deploy/compose.yaml`
  with etcd + `broker-1..3` (advertise `broker-N:9092`, D12), a `create-topics` job that
  waits for all 3 brokers then makes `chat` with 6 partitions (D11), and `mk` for
  `docker compose run`. One image (`deploy/Dockerfile`, Rust 1.96.0 + protoc) with
  `mk-broker` and `mk`. See `deploy/README.md`.
  Tested 2026-12-08 with #14 merged in: all 3 brokers register, `chat` is placed
  round-robin over them and `mk topics` shows it. Produce waits for the broker's
  Produce handler.
- `mk consume` (branch `feat/cli-consume`, assign mode, D14): its own fetch loop in
  `crates/cli`, one connection per partition (D5), ListOffsets for the start (latest,
  or earliest with `--from-beginning`), long-poll Fetch, partial tail dropped and CRCs
  checked (D5, D2), out-of-range reset with a warning (D8), leader refresh and back-off
  on errors. Flags `-p`, `-n`, `--max-wait-ms`, `-v`, `--key-separator` (round-trips
  with `mk produce`). Tested against the CLI's fake broker; can move onto Track 2's
  consumer once it lands. Real-broker test waits for the broker's Fetch (Track 1).

## Ready for other tracks to use
- `mk-protocol` (all request/response bodies, `assign_offsets` for storage,
  `CreateTopicRequest::validate` for the broker).
- `mk-client`: `Connection`, `Cluster`, `ClientError` (Track 2 can swap `GroupError`
  for `ClientError`), and the `Producer`.
- `mk` for manual tests: `mk create`, `mk produce`, `mk topics`, `mk offsets`.
- For apps in Compose (e.g. `apps/stats`), once #18 merges: join the default network
  and bootstrap from `broker-1:9092,broker-2:9092,broker-3:9092`, etcd at `etcd:2379`.

## Blocked on / needs from others
- #18: Goon's review and merge.
- End-to-end produce in Compose: storage (#8–#11) on main and the broker's Produce and
  Fetch handlers (Track 1). `mk consume` against a real broker needs the same Fetch.

## Contract change requests
- none
