# Track 3: Producer, Chat & Deploy
Owner: Arthur Pasomthong · Reviewer: Aung Htin Kyaw · Updated: 2026-12-09

Paths: `crates/protocol`, `crates/client` (producer module), `crates/cli`, `apps/chat-tui`, `apps/gateway`, `web/`, `deploy/`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M1 protocol codec and producer, M2 `mk` CLI with `mk consume`, M3 Docker Compose with
the stats group, and both contracts decided: on main. M4 stretch, chat TUI: in review
(#25). Demo runbook: in review (#23).

## Done on main
- protocol contract (`docs/contracts/protocol.md`, #3), decided (#24, PLAN §6): D1–D6
  and D8–D12 written in, the nine open questions answered.
- `mk-protocol` codec (#4): every contract section §1–11, including CreateTopic (D11),
  plus broker helpers `assign_offsets` (D4, returns each message's byte range),
  `FetchResponse::encode_frame_prefix` (sendfile path) and `CreateTopicRequest::validate`.
  Magic 1 (D2), lowercase-only topic names (D9), unknown versions close the connection
  and Metadata leaves out missing topics (D1).
- client contract (`docs/contracts/client.md`, #5), decided (#26, PLAN §6), with
  Track 2's group API (#15, #16, #17) and the consumer API from `etcd-keys.md` §8
  (marked future work; apps use `GroupMember` and their own fetch loops).
- producer in `crates/client/src/producer/` (#6): batching, key-hash partitioning (CRC32
  mod partition count, D7), at-least-once retries, `max_message_bytes` (D6).
- shared client files (#6, D7): `conn.rs` (`Connection`), `metadata.rs` (`Cluster`, with
  `broker_address` for one fetch connection per partition, D5) and `error.rs` (the one
  `ClientError` with Track 2's `Etcd`, `NotOwner`, `RebalanceFailed`, `InvalidName`).
  `tokio` is a normal `mk-client` dependency; the `group` feature gates only
  `etcd-client`, `getrandom` and `tracing`.
- `mk` CLI (#7): `mk create` (`--partitions`, `--if-not-exists`), `mk produce` (stdin
  lines, `--key`, `--key-separator`, `--partition`, `-v`), `mk topics`, `mk offsets`;
  bootstrap from `-b` or `MK_BOOTSTRAP`. `mk offsets` shows a partition's error in its
  own row and still prints the others, then exits 1 (#22, asked for by Goon).
- Docker Compose (#18; P5 Phase 1, W6): `deploy/compose.yaml` with etcd + `broker-1..3`
  (advertise `broker-N:9092`, D12), a `create-topics` job that waits for all 3 brokers
  then makes `chat` with 6 partitions (D11), and `mk` for `docker compose run`. One image
  (`deploy/Dockerfile`, Rust 1.96.0 + protoc) with `mk-broker` and `mk`, built once by
  `broker-1` (`pull_policy: never`); no etcd host port; brokers `restart: on-failure:5`.
  See `deploy/README.md`.
- `mk-stats` in the image and two stats services in Compose (#30, D13): `stats-1` and
  `stats-2` in the group `stats` on topic `chat`, started by `up`.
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
- Chat TUI (#25, `feat/chat-tui`; P4, D7, D14): `mk-chat -u <name> -r <room>`. A room is
  a key on `chat`, so it lives on one partition; the client sends with the producer
  (linger 0) and reads only that partition with `PartitionReader`, now public in
  `crates/cli` (`Start::Recent(n)` loads the last 50 messages). A line shows only after
  it comes back from the log. In the image as `mk-chat`, in Compose as the `chat` service
  (`docker compose run --rm chat -u alice -r room1`). The image builds all four
  binaries (`mk-broker`, `mk`, `mk-stats`, `mk-chat`).
- Demo runbook (#23, `docs/deploy-runbook`; PLAN §1): `deploy/README.md` walks the demo
  step by step in Compose, chat included; merges after #25.
- After the demo (Goon's #25 review): move `PartitionReader` and the key hash into
  `mk-client`; that changes the client's public API, so it needs a group decision first.

## Ready for other tracks to use
- `mk-protocol` (all request/response bodies, `assign_offsets` for storage,
  `CreateTopicRequest::validate` for the broker).
- `mk-client`: `Connection`, `Cluster`, `ClientError` (Track 2 can swap `GroupError`
  for `ClientError`), and the `Producer`.
- `mk` for manual tests: `mk create`, `mk produce`, `mk topics`, `mk offsets`,
  `mk consume`.
- Compose with etcd, 3 brokers, the `chat` topic and the stats group:
  `docker compose -f deploy/compose.yaml up -d` (see `deploy/README.md`).
- Compose for apps (e.g. `apps/stats`): add a service on `image: mini-kafka:dev` (or
  its own build) in the default network; bootstrap from
  `broker-1:9092,broker-2:9092,broker-3:9092`, etcd at `etcd:2379`.

## Blocked on / needs from others
- #25, then #23: Goon's merge (both approved).

## Contract change requests
- none
