# Design Decisions: Mini Kafka

<!-- Template:
## D#: [title]
- **Status:** decided / open
- **Owner:** area owner or "group"
- **Options considered:** A) ... B) ... C) ...
- **Chosen:** ...
- **Why:** ...
-->

---

## Scope (from the proposal, 2026-11-20)

### P1: Language
Rust + tokio, custom binary protocol over TCP.

### P2: Coordination
etcd instead of ZooKeeper (leases, watches, transactions), via the `etcd-client` crate.
The professor confirmed etcd can fully replace ZooKeeper.

### P3: Guarantees
At-least-once delivery, order within a partition, CRC32 on every message.
Out of scope: replication (stretch goal), exactly-once, user accounts.

### P4: Demo
Group chat app on Mini Kafka, read by chat clients, a statistics service and an
archiver (several consumer groups on one log).

### P5: Deployment
Phase 1 Docker Compose on one machine → Phase 2 several laptops on a local network
→ Phase 3 (optional) cloud VMs.

---

## Workflow (2026-11-22)

### W1: Hosting
- **Chosen:** private repo on Goon's personal GitHub, teammates as collaborators.
- **Rejected:** GitHub Organization (shared ownership, but extra setup not needed).

### W2: Code layout
- **Chosen:** one Cargo workspace. `crates/` = protocol, storage, broker, client, cli;
  `apps/` = chat-tui, gateway, stats, archiver. Packages prefixed `mk-`; CLI binary is `mk`.
- **Rejected:** one crate with many binaries (shared `src/`, merge conflicts, slow builds);
  separate repos per component (too heavy for 3 people, protocol changes need syncing).
- **Why:** matches the division of labour; `storage` is separate from `broker` so it can be
  tested without networking.

### W3: Git workflow
- **Chosen:** feature branches + pull requests into a protected `main` (1 review);
  Conventional Commits with the crate as scope.
- **Rejected:** pushing directly to `main` (one broken push blocks everyone).

### W4: Name and toolchain
Repo `mini-kafka`, Rust edition 2024, toolchain pinned in `rust-toolchain.toml`.

---

## Team (2026-11-22)

### T1: Decision authority
- **Chosen:** two levels. Area owners decide inside their own area; shared contracts
  (wire protocol, storage API, client API, etcd key layout) are decided by the whole group.
  Every decision is added to this file through a PR.
- **Rejected:** one lead architect deciding everything (others can't defend the design).

### T2: Work split
Contracts first (M0, together), then three parallel tracks.

| Track | Owner | Reviewer | Paths |
|---|---|---|---|
| 1. Broker & Storage | Aung Htin Kyaw | Hardik Vijay | `crates/storage`, `crates/broker` |
| 2. Coordination & Groups | Hardik Vijay | Arthur Pasomthong | `crates/client` (consumer + group modules), `apps/stats`, `apps/archiver` |
| 3. Producer, Chat & Deploy | Arthur Pasomthong | Aung Htin Kyaw | `crates/protocol`, `crates/client` (producer module), `crates/cli`, `apps/chat-tui`, `apps/gateway`, `apps/moderator`, `web/`, `deploy/` |

Owners and reviewers assigned 2026-12-04. Each track's reviewer approves every PR in
that track, so at least two members understand every part of the system.

| Stage | Track 1 | Track 2 | Track 3 |
|---|---|---|---|
| M0 (together) | Contracts: wire messages, storage API, client API, etcd keys | same | same |
| M1 | Segment files + offset index | etcd registries with leases | Protocol codec + producer client |
| M2 | Broker serves produce/fetch | Algorithm 1 + transactional ownership | CLI (`mk`) |
| M3 | sendfile, long-polling, retention, CRC recovery | Consumer client + offset commits | Docker Compose |
| Integration | Phase 1 end to end | same | same |
| M4 | - | Stats + archiver | Chat TUI, gateway, web page |

---

## Architecture (M0, decided 2026-12-06)

All four M0 drafts were reviewed and agreed by the whole group on 2026-12-06.
Contracts: `docs/contracts/protocol.md` (#3), `client.md` (#5), `storage.md` (#8),
`etcd-keys.md` (#12). Where a decision below differs from a draft, the decision wins and
the draft is updated to match (see `docs/PLAN.md`).

### D1: Wire protocol basics
- **Chosen:** `u32` big-endian length prefix, max frame 16 MiB; Kafka-style `string`,
  `bytes`, `array`; headers with Kafka's api_key numbers (0 Produce, 1 Fetch, 2 ListOffsets,
  3 Metadata, 19 CreateTopic); responses in request order per connection; Kafka error code
  numbers; every API v0, an unknown version closes the connection; Metadata leaves out
  topics that do not exist.
- **Why:** Kafka's numbers keep Kafka's docs and tools usable as a reference.

### D2: Message format
- **Chosen:** Kafka v1 message layout (offset, size, CRC32, magic, attributes, timestamp,
  key, value) with **magic = 1**. CRC32 (IEEE) covers magic..value; `offset` is outside the
  CRC. The producer sets the timestamp (CreateTime).
- **Rejected:** magic 0 (Kafka uses 0 for the layout without a timestamp); broker-set
  timestamps (would force a CRC recompute on every produce).

### D3: Offsets
- **Chosen:** logical offsets (0, 1, 2, … per partition). A committed offset is the
  **next offset to read**.
- **Rejected:** byte offsets (the 2011 paper): no consecutive numbering, lag not countable in
  messages, wrong offsets read garbage.

### D4: Stored format and offset stamping
- **Chosen:** stored format = wire format, so Fetch can sendfile. Storage calls
  `mk_protocol::assign_offsets` inside `Log::append`, under the partition's writer lock
  (`mk-storage` depends on `mk-protocol`). `assign_offsets` returns **each message's byte
  range** within the set (`Vec<Range<usize>>`; the count is its length), so storage
  indexes without parsing the set twice.
- **Rejected:** the broker stamping offsets itself (needs the same lock in a worse place).

### D5: Fetch semantics
- **Chosen:** the broker cuts at `max_bytes` without parsing; the client drops a partial
  tail. The broker always returns **at least one whole message** (Kafka KIP-74), so a
  response may exceed `max_bytes`. Long-poll fetches use their own connection; the consumer
  opens one fetch connection per partition.
- **Rejected:** client retries with a bigger `max_bytes`; broker trimming to a boundary.

### D6: Size limit
- **Chosen:** one `max_message_bytes` (1 MiB) from one deploy setting, shared by broker,
  storage and producer. It measures the **whole message including its 12-byte header**
  (`offset` + `size`), as storage's `check_message_size` and the producer's
  `Message::encoded_len` already do.

### D7: Client crate
- **Chosen:** one `mk-client` crate: `producer/` (Track 3), `consumer/` and `group/`
  (Track 2), shared `conn.rs`, `metadata.rs`, `error.rs`. One request in flight per
  connection; one `ClientError` (`#[non_exhaustive]`, `Clone`); the producer has one request
  in flight in total; key hash = CRC32 mod partition count; a `group` Cargo feature gates
  only `group/`, so producer-only tools skip `etcd-client`. `ClientError::Etcd` holds an
  `Arc<dyn Error + Send + Sync>` (so `ClientError` stays `Clone`) and exists in every build,
  with or without the feature.

### D8: Durability (revised 2026-12-06 after the #8 reviews)
- **Chosen:** **fsync before ack.** `Log::append` writes the set, fsyncs the segment
  (`sync_data`), then publishes the new `high_watermark`, and only then does the broker ack
  the Produce. New segment files and partition directories are followed by an fsync of
  their directory. "Acked" therefore means "on disk", and offsets never go backwards after
  a crash. The cost is one fsync per Produce request (the producer batches).
- **Rejected:** fsync on a 1 s timer (a machine crash truncates the log, so offsets are
  reused and a consumer can silently skip messages, as the #8 reviews showed); expose only
  after flush (the paper; still loses acked messages, and adds up to 1 s chat latency).
- The consumer still treats a committed offset past the log end as a reset with a warning,
  as a safety net.

### D9: Topic names
- **Chosen:** topic names use **lowercase** `[a-z0-9._-]`, 1 to 200 characters, not `.` or
  `..`. Group names and consumer ids keep `[A-Za-z0-9._-]`. Checked by the broker at
  CreateTopic and by `mk-client` before building etcd keys.
- **Why:** macOS disks are case-insensitive; lowercase-only makes `Chat`/`chat` impossible.

### D10: Coordination through etcd
- **Chosen:** the key layout in `etcd-keys.md` §2 (root `/mk/`, plain-text values, decimal
  numbers sorted numerically in code). Consumers use etcd directly for group keys only;
  partition leaders come from the Metadata API. No group APIs in the protocol.

### D11: Topic creation and placement
- **Chosen:** a **CreateTopic API** (api_key 19: `topic`, `partitions` → `error`; errors 17,
  36, 37). The receiving broker validates, places partitions round-robin over live brokers
  from a random start, and writes all partition keys in one etcd transaction. 1 to 128
  partitions. Placement never changes after creation.
- **Rejected:** auto-create on produce; `mk` writing etcd directly.

### D12: Broker registry and failures
- **Chosen:** brokers register `/mk/brokers/<id>` → advertised `host:port` on a 10 s lease
  (create-only write, keep-alive every TTL/3, lease revoked on clean shutdown,
  `advertised_addr` setting). Partitions are **pinned**: while a broker is down its
  partitions report `leader = -1`. If keep-alive fails, the broker **keeps serving**, logs a
  warning and re-registers in the background.
- **Why (keep serving):** with pinned partitions no other broker can take over, so stopping
  would only turn an etcd hiccup into downtime.
- **Rejected:** another broker taking over at a stored high watermark; stopping on lease loss.

### D13: Consumer groups
- **Chosen:** members on a 10 s lease; the paper's Algorithm 1 (read members and partitions
  at one etcd revision, watch from the next, create-only claims on owner keys, random
  back-off, give up after 10 rounds). Commits are guarded by a lease compare on the owner
  key, one transaction per `commit()`.
- **Rejected:** an elected group leader assigning everything; unguarded commits.

### D14: Consumer API
- **Chosen:** group mode (`poll`, manual `commit`, `close`) plus an **assign mode** with no
  group and no etcd, used by chat clients. Reset policy `Earliest` / `Latest`.
- **Rejected:** one consumer group per chat user.

---

## Working agreements (2026-12-06)

### W5: Reviews and syncs (until the 2026-12-09 deadline)
- A PR is reviewed by its track's reviewer **within 4 hours** (awake hours).
- A short sync **every evening** (~15 min): each member reads out their status file.
- Schedule: see `docs/PLAN.md`.

### W6: Scope for the 2026-12-09 deadline
The whole project is due **Wednesday 2026-12-09**. Scope is cut to one working path
that shows the paper's ideas end to end.
- **Must:** protocol codec, producer, `mk` CLI (produce, topics, consume), storage with
  fsync before ack (D8),
  broker (Produce, Fetch with long-poll, ListOffsets, Metadata, CreateTopic, etcd
  registration), consumer groups with Algorithm 1 and guarded commits, one group app
  (`apps/stats`), Docker Compose with 3 brokers + etcd.
- **Stretch (only after the must list works):** chat TUI on assign mode, sendfile (reads
  copy until then), minimal log reopen after a broker restart, Phase 2 on laptops.
- **Cut:** gateway and web page, archiver, retention, full crash recovery, benchmarks.
- Contract docs (`docs/contracts/`) are updated from draft to decided **last**; until then
  DECISIONS.md wins wherever they disagree.
