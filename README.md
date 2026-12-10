# Mini Kafka

A distributed, partitioned, pull-based log in Rust, rebuilt from the paper
*Kafka: a Distributed Messaging System for Log Processing* (Kreps, Narkhede, Rao, NetDB 2011).
Coordination uses **etcd** instead of ZooKeeper. On top of it run a terminal chat, a
browser chat with live moderation, and a statistics consumer group.

**Team:** Aung Htin Kyaw (Goon) · Arthur Pasomthong · Hardik Vijay

GOMS final project, MUIC, December 2026.

## What it does

- **Topics split into partitions**, placed round-robin over the live brokers when the topic is
  created and never moved (D11).
- **Append-only logs on disk:** each partition is a folder of 64 MiB segment files with a
  sparse offset index. Offsets count messages: 0, 1, 2… (D3).
- **fsync before ack (D8):** a producer's request is written, fsynced, and only then made
  readable and acknowledged.
- **Pull consumers with long-poll:** a Fetch names an offset and a byte limit; at the end of
  the log the broker holds it until new data arrives (D5).
- **Consumer groups** with the paper's Algorithm 1 over etcd: leases, watches and
  create-only claims, plus guarded offset commits (D13).
- **Assign mode** for clients that read chosen partitions without a group (D14).
- **Crash recovery:** a restarted broker reopens its logs, cuts a half-written tail and
  checks its partitions against etcd.
- **Kafka v1 wire format** (a subset): Produce, Fetch, ListOffsets, Metadata, CreateTopic (D1, D2).
- **Apps on top:** `mk-stats` (a consumer group counting messages per room), `mk-chat`
  (terminal chat), `mk-gateway` (browser chat over WebSockets) and `mk-moderator`
  (a second consumer group that hides bad messages and bans repeat offenders).

```
 mk produce · mk-chat · mk-gateway ──produce──▶  mk-broker 1 │ 2 │ 3  ◀──fetch── mk-stats · mk-moderator (groups)
                                                  (partition logs on            mk consume · mk-chat · mk-gateway (assign mode)
                                                   each broker's disk)
                                                          ▲
                         etcd: brokers, topic placement, group members, owners, offsets
```

## How it compares to the paper

| | The paper (2011) | Mini Kafka |
|---|---|---|
| Storage | Segment files (~1 GB) | Same idea, 64 MiB segments |
| Reading | Pull: offset + max bytes | Same, plus long-poll |
| Consumer groups | Algorithm 1, no master | Same, plus guarded commits |
| Delivery | At-least-once, order per partition | Same |
| Replication | None | None (a restarted broker reopens its log) |
| Coordination | ZooKeeper ephemeral nodes + watches | etcd leases + watches + transactions |
| Message address | Byte offset | Logical offset 0, 1, 2… |
| Offset index | Not needed | Sparse `.index` per segment (as Kafka 0.8 added) |
| Durability | Flush every N messages or T seconds | fsync before every ack |
| Transfer | sendfile zero-copy | Plain read and copy |

## Run it (Docker Compose)

Needs Docker. From the repo root:

```sh
alias dc='docker compose -f deploy/compose.yaml'
dc up -d --build                  # etcd, 3 brokers, stats-1 and stats-2, then the "chat" topic (6 partitions)
dc run --rm mk topics             # brokers, partitions and their leaders
dc run --rm mk consume chat -v    # terminal 1: prints messages as they arrive
dc run --rm mk produce chat --key-separator :   # terminal 2: type lines like room1:hello
dc logs -f --tail 0 stats-1 stats-2             # the consumer group's counts and lag
dc run --rm chat -u alice -r room1              # terminal chat (open a second one as bob)
dc down -v                        # stop and forget everything
```

Clients run inside the Compose network, because brokers advertise their Compose names
(`broker-N:9092`). The full demo runbook, with what to expect at each step and how to
reset, is in [`deploy/README.md`](deploy/README.md).

### Browser chat with moderation

The overlay in `deploy/public/` adds the gateway, the web page and two moderators:

```sh
alias dcw='docker compose -f deploy/compose.yaml -f deploy/public/compose.yaml'
dcw up -d --build                 # everything above, plus gateway, moderator-1 and moderator-2
```

Open <http://localhost:8080>, pick a name and a room. Each browser tab is one chat
client: it produces with the room as the key and reads only that room's partition.
The moderators are a consumer group (`moderation`) on the `chat` topic. They write hide
and ban events to a one-partition `moderation` topic, which the gateway applies; the chat
log itself never changes. `stop` or `kill` one moderator to watch the other take over.

To share the page outside your machine, `dcw --profile public up -d` also starts a
Cloudflare quick tunnel; `dcw logs tunnel` prints its public `https://….trycloudflare.com`
address. **Anyone with that link can post**, and there is no login, so stop the tunnel
when you are done.

## Command-line tool (`mk`)

| Command | What it does |
|---|---|
| `mk create <topic> --partitions N` | Create a topic (lowercase name, 1–128 partitions) |
| `mk produce <topic>` | Send stdin, one record per line (`--key-separator :` splits key and value) |
| `mk topics` | List brokers, topics, partitions and leaders |
| `mk offsets <topic>` | Earliest and latest offset and message count per partition |
| `mk consume <topic>` | Print messages as they arrive (`--from-beginning`, `--partition`, `-n`) |

All commands take `-b`/`--bootstrap host:port,…` or `MK_BOOTSTRAP` (default `localhost:9092`). Run `mk <command> --help` for every option.

## Repository layout

| Path | Package | What it is |
|---|---|---|
| `crates/protocol` | `mk-protocol` | Wire format: framing, encode/decode, CRC32 |
| `crates/storage` | `mk-storage` | Segment files, sparse offset index, fsync, crash recovery |
| `crates/broker` | `mk-broker` | Broker: etcd registration, Metadata, CreateTopic, Produce, Fetch (long-poll), ListOffsets |
| `crates/client` | `mk-client` | Producer with batching, shared connection and metadata code, consumer groups (feature `group`) |
| `crates/cli` | `mk` | Command-line tool, including the assign-mode reader used by `mk consume` and the chat apps |
| `apps/stats` | `mk-stats` | Consumer group that counts messages per room and reports lag |
| `apps/chat-tui` | `mk-chat-tui` | Terminal group chat (binary `mk-chat`) |
| `apps/gateway` | `mk-gateway` | Browser chat: serves `web/index.html` and a WebSocket per tab, applies moderation |
| `apps/moderator` | `mk-moderator` | Consumer group that writes hide and ban events to the `moderation` topic |
| `web/` | — | The chat page |
| `apps/archiver` | `mk-archiver` | Cut for time: a placeholder binary that does nothing yet |
| `deploy/` | — | Dockerfile, Compose file and demo runbook; `deploy/public/` for the browser chat |
| `docs/` | — | Design decisions, contracts, plan, contributing guide |

## Build and test from source

Needs the Rust toolchain in `rust-toolchain.toml`, and **protoc** (etcd-client generates
its gRPC code at build time): `brew install protobuf` on macOS,
`sudo apt install protobuf-compiler libprotobuf-dev` on Debian/Ubuntu.
Storage uses Unix file APIs, so on Windows use WSL2.

```sh
cargo build
cargo test                        # unit tests
docker run -d --name mk-etcd -p 2379:2379 gcr.io/etcd-development/etcd:v3.6.15 \
  etcd --listen-client-urls=http://0.0.0.0:2379 --advertise-client-urls=http://127.0.0.1:2379
ETCD_ENDPOINTS=127.0.0.1:2379 cargo test --workspace --all-features -- --include-ignored --test-threads=1   # plus the etcd tests
```

The etcd tests share one etcd, so they run one at a time (`--test-threads=1`).

A broker reads its settings from flags or environment variables: `MK_BROKER_ID`,
`MK_BIND_ADDR` (default `127.0.0.1:9092`), `MK_ADVERTISED_ADDR`, `MK_ETCD_ENDPOINTS` and
`MK_DATA_DIR`.

## Design documents

- [Design decisions D1–D14](docs/DECISIONS.md)
- Contracts: [protocol](docs/contracts/protocol.md) · [storage](docs/contracts/storage.md) · [client](docs/contracts/client.md) · [etcd keys](docs/contracts/etcd-keys.md)
- [Plan and scope](docs/PLAN.md) · [Contributing](docs/CONTRIBUTING.md) · [Agent rules](docs/AGENTS.md)

## Tested

- End to end in Compose: placement, produce and live consume, replay, group split and
  rebalance on `stop` (instant) and `kill` (after the 10 s lease), terminal chat with
  several clients, broker restart keeping its offsets.
- Load: 1,000,000 messages over 50 rooms were produced in about 5.4 s on one laptop
  (3 brokers in Docker), and the stats group counted every room exactly 20,000 times
  with lag 0.
- The browser chat and moderation were shown live in the final presentation.

## Not built

Replication, time-based retention, sendfile zero-copy, the archiver, and running brokers on
separate machines. See the scope cut (W6) in [DECISIONS.md](docs/DECISIONS.md).
