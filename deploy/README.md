# Deploy: Phase 1, Docker Compose

3 brokers + etcd on one machine (P5, W6). Run every command from the repo root.

```sh
docker compose -f deploy/compose.yaml up -d --build    # etcd, broker-1..3, then the chat topic
docker compose -f deploy/compose.yaml logs -f create-topics
docker compose -f deploy/compose.yaml run --rm mk topics
```

## Demo runbook (PLAN §1)

**Before the demo.** Build the image ahead of time (a cold build takes a few minutes), then
start from a clean cluster:

```sh
alias dc='docker compose -f deploy/compose.yaml'   # in every terminal, from the repo root
dc build
dc down                                            # forget any earlier run (see Reset below)
```

Open three terminals: **T1** consumer, **T2** producer, **T3** commands and stats.

**0. Start the cluster** (T3). etcd, 3 brokers, then a job that creates `chat`.

```sh
dc up -d
dc logs create-topics        # "created topic "chat" with 6 partitions" + the placement table
```

**1. Topic placement** (T3). The 6 partitions are spread round-robin over the 3 brokers
from a random start (D11), and placement never moves.

```sh
dc run --rm mk topics
dc run --rm mk create demo --partitions 3     # optional: create one live
```

**5 → 2. Live consumer, then produce.** Start the consumer first so the audience sees
messages arrive. `mk consume` reads every partition directly (assign mode, D14), one
long-poll Fetch per partition: it prints a message the moment it is stored.

```sh
dc run --rm mk consume chat -v                          # T1: waits
dc run --rm mk produce chat --key-separator :           # T2: type lines, Ctrl-D to end
```

Type in T2, one per line: `room1:hello`, `room2:hi`, `room1:how are you`. T1 shows each
one at once as `partition P offset O key room1: hello`. Point out:

- **Same room, same partition, in order:** the key is hashed to pick the partition (D7),
  and order holds within a partition.
- **Offsets count 0, 1, 2… per partition** (D3). Each message was fsynced to disk before
  the producer got its ack (D8).

```sh
dc run --rm mk offsets chat                                          # T3: messages per partition
dc run --rm mk consume chat --from-beginning --key-separator : -n 3  # T3: replay from offset 0
```

The replay shows the log is kept: a consumer can reread it from any offset (the paper's
pull model).

**Chat** (P4). Close T1 and T2 (Ctrl-C, Ctrl-D) and
start two chat clients in the same room. Each needs a real terminal.

```sh
dc run --rm chat -u alice -r room1     # T1
dc run --rm chat -u bob -r room1       # T2
```

Type in either one; both windows show the line a moment later. Point out:

- **A room is a key** on the `chat` topic, so it lives on one partition (D7). The title
  shows which one (`chat/P`), and each client reads **only that partition** (assign mode,
  D14). That is the paper's reason for partitions: a consumer reads only what it needs.
- **Your own line appears only after it comes back from the log**, so every window shows
  exactly what the broker stored, in the same order.
- **It is the same log as before:** a client that joins late loads the room's last 50
  messages, and `room1:` lines typed into `mk produce` show up in the chat too.

Esc or Ctrl-C leaves the chat.

**3. Consumer group: two stats instances split the topic** (Track 2, `apps/stats`).
`stats-1` and `stats-2` both started with `dc up -d` and joined the group `stats`. Each prints per-room counts and each partition's lag every 5 s, and
commits.

```sh
dc logs -f stats-1 stats-2                  # T3: "owns 3 partitions ... chat/0 chat/1 chat/2"
```

Type a few `roomN:` lines into T2's producer and watch the counts and lag move. Point
out:

- **Algorithm 1 of the Kafka paper** (D13): each member reads the group at one etcd
  revision, computes its range, and claims its partitions with create-only owner keys
  on its lease. No leader decides; etcd's transactions settle any race.
- **Lag = high watermark − next offset** (D3): logical offsets make lag a count of
  messages.
- Several groups read one log independently: the chat clients and `mk consume` read the
  same `chat` topic without any group (P4).

**4. Kill a member: the other takes over from the committed offsets** (T3, in a second
window next to the logs).

```sh
dc stop stats-1     # clean leave: stats-2 "owns 6 partitions" at once
dc start stats-1    # rejoins with a new id: back to 3 and 3
dc kill stats-2     # crash: stats-1 takes over after the 10 s lease expires
```

- **`stop`** sends SIGTERM: the member commits, revokes its lease (its owner keys go
  with it), and the watch tells the other member at once.
- **`kill`** gives no warning: the owner keys stay until the 10 s lease expires, then the
  survivor rebalances. That is the failure detector (etcd leases instead of the paper's
  ZooKeeper ephemeral nodes).
- **Where the survivor starts:** each partition it takes over starts at its committed
  offset (D3, guarded commits D13). After `stop` that is exactly where the member left
  off, since it committed on SIGTERM. After `kill`, the messages it read since its last
  commit (up to 5 s of them) are read again and counted again: at-least-once (P3), so
  nothing is lost but some messages can be processed twice.

Bring it back with `dc start stats-2`.

**Reset between rehearsals:** close every chat and `mk consume` window first (Esc or
Ctrl-C), then `dc down` and `dc up -d`. Nothing is kept (no volumes), so the chat history
starts empty again. A `dc run` container that is still open survives `dc down` (even with
`--profile tools` or `--remove-orphans`) and keeps the network busy ("Resource is still in
use"). If one is stuck, remove everything of the project, then `dc down` again:

```sh
docker rm -f $(docker ps -aq --filter label=com.docker.compose.project=mini-kafka)
dc down
```

## How it fits together

| Service | What | Settings |
|---|---|---|
| `etcd` | coordination (D10, D12) | no host port (no password); use `exec etcd etcdctl` |
| `broker-1..3` | `mk-broker`, ids 1–3 | bind `0.0.0.0:9092`, advertise `broker-N:9092` (D12); `restart: on-failure:5` |
| `create-topics` | waits for 3 brokers, then `mk create chat --partitions 6 --if-not-exists`, then exits | `TOPIC`, `PARTITIONS`, `BROKERS` |
| `stats-1`, `stats-2` | `mk-stats`, two members of the group `stats` on `chat` (D13) | `MK_GROUP`, `MK_TOPICS`, `STATS_INTERVAL_SECS` (5), `MK_ETCD_ENDPOINTS` |
| `mk` | the CLI, only with `run` (profile `tools`) | `MK_BOOTSTRAP` = the 3 brokers |
| `chat` | `mk-chat`, only with `run` (profile `tools`); needs a terminal | `MK_BOOTSTRAP` = the 3 brokers |

- **Clients run inside the Compose network.** Brokers advertise their Compose names, which
  the host cannot resolve, so `mk` runs through `docker compose run` and apps run as
  services. Phase 2 (laptops) advertises each laptop's LAN address instead.
- **`create-topics` waits for all 3 brokers**, because CreateTopic places partitions over
  the brokers live at that moment and never moves them (D11).
- **No volumes.** `docker compose down` then `up` is a fresh cluster. `dc restart broker-N`
  (or `stop`, then `start`) keeps the container, so the broker reopens its logs (#21) and
  etcd still holds their placements: offsets carry on from where they were. A broker's
  data and etcd's placements belong together, so never reset one without the other.
- **Image:** one `mini-kafka:dev` image with `mk-broker`, `mk`, `mk-stats` and `mk-chat`,
  built with Rust 1.96.0
  and `protoc` (needed by `etcd-client`). Only `broker-1` has `build:`; the other services
  reuse the image by name, so a cold `up --build` builds it once.

## Checks

```sh
docker compose -f deploy/compose.yaml config --quiet         # the file is valid
docker compose -f deploy/compose.yaml exec etcd etcdctl get /mk/brokers --prefix
```

The second line should list 3 brokers with their advertised addresses.

**If something looks wrong during the demo:**

- `dc ps -a`: a broker that exited shows here; `dc logs broker-2` says why.
- `mk topics` shows `-1` as a leader: that broker's etcd lease expired (D12). Partitions
  are pinned, so they come back only when that broker re-registers.
- `mk consume` prints a `warning:` line and keeps retrying with back-off; it carries on
  by itself once the broker answers again.
- Anything stranger: `dc down`, then `dc up -d` (a few seconds once the image is built).
