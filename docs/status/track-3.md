# Track 3: Producer, Chat & Deploy
Owner: Arthur Pasomthong · Reviewer: Aung Htin Kyaw · Updated: 2026-12-08

Paths: `crates/protocol`, `crates/client` (producer module), `crates/cli`, `apps/chat-tui`, `apps/gateway`, `web/`, `deploy/`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M1 protocol codec and producer, M2 `mk` CLI with `mk consume`, M3 Docker Compose: on main.
`mk offsets` per-partition errors: in review.

## Done on main
- protocol contract (`docs/contracts/protocol.md`, #3): on main still a draft (magic 0,
  uppercase topic names). Moved to decided on branch `docs/protocol-decided`, in review
  (PLAN §6): D1–D6 and D8–D12 written in, the nine open questions answered.
- `mk-protocol` codec (#4): every contract section §1–11, including CreateTopic (D11),
  plus broker helpers `assign_offsets` (D4, returns each message's byte range),
  `FetchResponse::encode_frame_prefix` (sendfile path) and `CreateTopicRequest::validate`.
  Magic 1 (D2), lowercase-only topic names (D9), unknown versions close the connection
  and Metadata leaves out missing topics (D1).
- client contract (`docs/contracts/client.md`, #5): on main still the producer-half
  draft. Moved to decided on branch `docs/client-decided`, in review (PLAN §6), with
  Track 2's group API (#16, #17) and the consumer API from `etcd-keys.md` §8.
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
- Docker Compose (#18; P5 Phase 1, W6): `deploy/compose.yaml` with etcd + `broker-1..3`
  (advertise `broker-N:9092`, D12), a `create-topics` job that waits for all 3 brokers
  then makes `chat` with 6 partitions (D11), and `mk` for `docker compose run`. One image
  (`deploy/Dockerfile`, Rust 1.96.0 + protoc) with `mk-broker` and `mk`, built once by
  `broker-1` (`pull_policy: never`); no etcd host port; brokers `restart: on-failure:5`.
  See `deploy/README.md`.
- `mk consume` (#20, assign mode, D14): its own fetch loop in
  `crates/cli`, one connection per partition (D5), ListOffsets for the start (latest,
  or earliest with `--from-beginning`), long-poll Fetch, partial tail dropped and CRCs
  checked (D5, D2), out-of-range reset with a warning (D8), leader refresh and back-off
  on errors. Flags `-p`, `-n`, `--max-wait-ms`, `-v`, `--key-separator` (round-trips
  with `mk produce`). Can move onto Track 2's consumer once it lands.
  Tested 2026-12-08 against the fake broker and in Compose with the broker's #19 from a
  cold build: a running `mk consume` prints new messages as they arrive (long-poll),
  each key stays on one partition in order, and `--from-beginning` replays everything.

## In progress
- `mk offsets` per-partition errors (branch `fix/cli-offsets-row-errors`, asked for by
  Goon): a partition that cannot be read shows its error in its own row, the other rows
  still print, and the command exits 1.

## Ready for other tracks to use
- `mk-protocol` (all request/response bodies, `assign_offsets` for storage,
  `CreateTopicRequest::validate` for the broker).
- `mk-client`: `Connection`, `Cluster`, `ClientError` (Track 2 can swap `GroupError`
  for `ClientError`), and the `Producer`.
- `mk` for manual tests: `mk create`, `mk produce`, `mk topics`, `mk offsets`,
  `mk consume`.
- Compose for apps (e.g. `apps/stats`): add a service on `image: mini-kafka:dev` (or
  its own build) in the default network; bootstrap from
  `broker-1:9092,broker-2:9092,broker-3:9092`, etcd at `etcd:2379`.

## Blocked on / needs from others
- `fix/cli-offsets-row-errors`: Goon's review and merge.
- Demo in Compose on main: the broker's Produce and Fetch (#19, Track 1) and storage
  (#8–#11) merged.
- Demo steps 3–4: Track 2's `apps/stats` (consumer groups).

## Contract change requests
- none
