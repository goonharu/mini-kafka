# Contract: etcd Key Layout + Consumer API

Status: **decided (2026-12-09)** · Owner: Track 2 (Hardik) · Decided by: whole group (T1).
Implements `docs/DECISIONS.md` D7 (§9), D9 (§2), D10 (§1, §2), D11 (§4), D12 (§3),
D13 (§5–§7) and D14 (§8). Where this file and DECISIONS.md differ, DECISIONS.md wins.
Built in `crates/client/src/group/` (#15–#17); the broker side of §3 and §4 is Track 1's.
Builds on `docs/contracts/protocol.md`, `docs/contracts/storage.md` and
`docs/contracts/client.md`.

Every section gives the **chosen** option and the **rejected** one, with the idea behind it.

---

## 1. Scope

etcd holds the cluster's shared state (P2). Message data never goes through etcd.

| Provides | Does not provide |
|---|---|
| which brokers are alive and where (§3) | message bytes, offsets inside a log (`mk-storage`) |
| which broker serves each partition (§4) | partition leaders for clients: they use the Metadata API (protocol §7) |
| consumer group membership (§5) | replication or leader failover (out of scope, P3) |
| which consumer owns each partition, per group (§6) | wire-protocol group APIs (none; see §8) |
| committed offsets per group and partition (§7) | |

**Chosen (D10, answers protocol.md open question 3):** consumers use etcd **directly, but
only for group keys** (§5–§7). Partition leaders still come from the Metadata API, so
client.md §3 stays true for metadata. The protocol therefore needs no JoinGroup or
OffsetCommit API (Kafka paper: consumers coordinate through ZooKeeper).

## 2. Key conventions

| Key | Value | Lease | Written by |
|---|---|---|---|
| `/mk/brokers/<broker_id>` | advertised `host:port` | broker's | the broker (§3) |
| `/mk/topics/<topic>/partitions/<p>` | broker id | none | topic creation (§4) |
| `/mk/groups/<group>/members/<consumer_id>` | subscribed topics, comma-separated | member's | the consumer (§5) |
| `/mk/groups/<group>/owners/<topic>/<p>` | consumer id | owner's member lease | the owning consumer (§6) |
| `/mk/groups/<group>/offsets/<topic>/<p>` | next offset to read | none | the owning consumer (§7) |

- **Root `/mk/`**, so one etcd can be shared with other tools without collisions.
- **Names** never contain `/`, so every key splits cleanly.
- **Chosen (D9, answers storage Q6):** topic names use **lowercase** `[a-z0-9._-]`;
  group names and a consumer's `client_id` keep `[A-Za-z0-9._-]`. All are **1 to 200
  characters** (never empty), and `.` and `..` are rejected. Lowercase topics make
  `Chat`/`chat` impossible on case-insensitive disks (macOS). Producers may send any
  `client_id` in the request header; the rule applies only where a name goes into a
  key or a directory. The limit comes from the storage directory name
  `<topic>-<partition>` (storage.md §2): 200 + `-` + at most 10 digits (`i32`) =
  211 bytes, under ext4's 255-byte `NAME_MAX`. The consumer id (`client_id` + `-` +
  16 hex digits, §5) uses the `client_id` charset, may be longer than 200 characters,
  and is only used in etcd keys, never as a file name. Topic names are checked by the
  broker at CreateTopic (§4); `mk-client` checks every name before it builds a key
  (`validate_topic`, `validate_name`) and returns `InvalidName` (§8).
  *Rejected:* any UTF-8 name, escaped in etcd keys and in directory names: more freedom
  for users, but the escaping must be written and tested twice (etcd keys, storage dirs),
  and `etcdctl` output gets harder to read.
- **Numbers** (`broker_id`, `p`, offsets) are decimal text, not zero-padded, as in
  protocol `i32` / `i64`. etcd returns keys in byte order (`10` before `2`), so code
  **parses the number and sorts numerically**, never trusting etcd's order.
- **Prefix reads always end in `/`**: reading `/mk/topics/chat/` cannot match
  `/mk/topics/chat2/`.
- **Values are plain UTF-8 text**, so `etcdctl get --prefix /mk/` is readable during demos
  and debugging.
- *Rejected:* JSON values: room to add fields without a new key, but every reader needs
  a JSON parser and a schema, and a value change is still a contract change.

## 3. Broker registry

```
/mk/brokers/<broker_id>  ->  advertised host:port   (on the broker's lease)
```

- At startup a broker grants a lease (TTL **10 s**), then writes its key in a transaction
  that succeeds only if the key does not exist. A second broker started with the same id
  fails instead of overwriting the first.
- A broker that restarts within one TTL finds its old key still there (held by the old,
  dead lease). It retries registration until that lease expires, which takes at most
  one TTL.
- **Track 1 requirement (broker side, D12):** the broker keeps the lease alive every
  TTL/3. If keep-alive fails, it **keeps serving** Produce and Fetch, logs a warning and
  re-registers with a new lease in the background. Partitions are pinned (§4), so no
  other broker could take over; stopping would only turn an etcd hiccup into downtime.
  While its key is missing, Metadata reports its partitions at `leader = -1`.
  *Rejected:* stopping Produce and Fetch until re-registered.
- **Track 1 requirement (broker side):** on clean shutdown the broker revokes its lease,
  as consumers do (§5). Its key goes at once, so a clean restart registers immediately
  instead of waiting up to one TTL with its partitions at `leader = -1`.
- A crashed broker's key disappears within one TTL. The Metadata API (protocol §7)
  reports a partition's `leader` as its placed broker (§4) if that broker's key exists,
  else `-1`.
- The value holds `host:port` because the Metadata response carries both (protocol §7).
  It is the **advertised** address, a broker setting (`advertised_addr`), not the bind
  address: a broker in Compose binds `0.0.0.0:9092`, which no other machine can use, and
  on the Phase 2 laptops (P5) it must be the laptop's LAN IP (Kafka's
  `advertised.listeners`). **Track 1 requirement** (setting); deploy (Track 3) sets it.
- *Rejected:* no lease; the broker rewrites a heartbeat timestamp, and readers treat stale
  timestamps as dead. Works without leases, but every reader needs synced clocks and its
  own timeout rule; the lease puts that rule in one place (etcd).

## 4. Partition placement

```
/mk/topics/<topic>/partitions/<p>  ->  broker_id
```

- One key per partition. A topic's partition count = number of keys under
  `/mk/topics/<topic>/partitions/`; there is no separate count key.
  *Rejected:* one key per topic (`/mk/topics/<topic>` → list of broker ids): creation is a
  single put, but one change rewrites the whole list, and a watch cannot tell which
  partition changed.
- A topic is created in **one transaction**: it succeeds only if
  `/mk/topics/<topic>/partitions/0` does not exist, and then writes all partition keys.
  Every topic has partition 0, so this stops two creators from creating the same topic
  twice. A topic has **1 to 128 partitions**: the transaction writes one key per
  partition, and etcd's default `--max-txn-ops` is 128.
- Partitions are placed round-robin over the brokers alive at creation time, **starting
  at a random broker** (as Kafka does), so 1-partition topics do not all land on the
  same broker.
- **Chosen (D11, D12, answers storage Q4, leadership moves without replication):**
  **pinned**. Placement never changes after creation: a partition stays on its broker, and is
  unavailable (`leader = -1`, §3) while that broker is down. No data is lost, offsets
  never jump, and the archiver's history stays complete. Producers and consumers retry
  on error 6 / `leader = -1` within the client's retry budget (client.md §8; Track 3 is
  looking at a time budget, Kafka KIP-91). A broker that leaves for good (e.g. a laptop)
  keeps its partitions at `leader = -1`; accepted for the demo. No replication (P3).
  *Rejected:* a new broker takes over at the old `high_watermark` stored in etcd. The
  partition stays writable, but it needs a new key (e.g. `/mk/topics/<topic>/hwm/<p>`)
  and something that moves leaders. The stored value is either stale (written on a
  timer: offsets get reused, and committed offsets point at different messages) or costs
  one etcd write per Produce. History left on the old broker is lost to consumers.
- **Chosen (D11, answers protocol Q4, topic creation):** a **CreateTopic API**
  (api_key 19, `topic:string  partitions:i32` → `error:i16`). The broker that receives
  it checks the name (§2) and the partition count, places partitions round-robin over
  live brokers (§3) and runs the creation transaction above. Error codes, with Kafka's
  numbers (protocol §11): **17** bad topic name, **37** partition count outside 1–128,
  **36** topic already exists. Only brokers write `/mk/topics/`, and producer-only
  clients stay etcd-free (client.md §3, §9 below). `mk create` sends it.
  *Rejected:* auto-create on first produce (a typo creates a topic, and the partition
  count is a broker default); `mk` running the creation transaction against etcd itself
  (no protocol change, but `mk` then needs `etcd-client` and the key layout, which
  breaks client.md §3 and the producer-only Cargo feature, §9).

## 5. Group membership

```
/mk/groups/<group>/members/<consumer_id>  ->  topic1,topic2   (on the member's lease)
```

- **Consumer id = `<client_id>-<random 64-bit hex>`**, generated once per process and never
  reused. A restarted consumer is a new member. (§7 relies on this.)
- On start a consumer grants a lease (TTL **10 s**, keep-alive every TTL/3), then writes
  its member key in a transaction that succeeds only if the key does not exist.
  Built as `Membership::join` (#15).
- A crashed consumer's member key, and every owner key on the same lease (§6), disappear
  within one TTL. The rest of the group then rebalances.
- On clean shutdown the consumer revokes its lease, so the group rebalances at once
  instead of waiting for the TTL.
- **If keep-alive fails** (a renewal fails, etcd reports the lease gone, or no answer
  arrives before the lease would expire), `mk-client` **marks the member lost**
  (`Membership::is_lost`, `lost_signal`), and `rebalance` (§6) then returns `Etcd`. The
  lease, member key and owner keys must be assumed gone. The **app** stops fetching,
  drops every buffered record, and rejoins as a new member with a new consumer id and a
  new lease, then rebalances (`apps/stats` does this, #27). Otherwise a consumer cut off
  from etcd keeps delivering records from partitions that already have a new owner; the
  guarded commit (§7) stops its commits, but not its deliveries. Rejoining inside
  `mk-client` is future work.
- *Rejected:* no lease; members write heartbeat timestamps and a sweeper deletes stale
  ones. Same clock and timeout problems as the §3 rejected option, plus a sweeper process
  to run.

## 6. Partition ownership (Algorithm 1)

```
/mk/groups/<group>/owners/<topic>/<p>  ->  consumer_id   (on the owner's member lease)
```

Rebalance per consumer C in group G, following Algorithm 1 of the Kafka paper (2011)
(D13). Built as `GroupMember::rebalance` (#16), which returns the owned partitions and
the watch from step 1.

1. **Read, then watch from the same revision:** C reads `/mk/groups/<G>/members/` and,
   for each subscribed topic, `/mk/topics/<topic>/partitions/` in **one transaction**, so
   both come from one etcd revision R. It then watches all of those prefixes starting at
   R+1 (`WatchOptions::with_start_revision`). A member that joins between the read and
   the watch is still seen. Any watch event starts a rebalance: the caller stops
   fetching and calls `rebalance` again. A canceled watch (e.g. its start revision was
   compacted) is an error, and the caller also rebalances. One read is one transaction,
   so at most **127 subscribed topics** (etcd's default `--max-txn-ops` is 128). A
   broker going down does not change the set of partitions, because placement is
   static (§4).
2. **Release:** C deletes its own owner keys, each delete guarded by a lease compare, so
   a key that already has a new owner stays. `rebalance` does **not** commit: only
   offsets already written by `commit()` (§7) count. The app may call `commit()` itself
   before calling `rebalance` (`apps/stats` does on a watch event, #27). Records polled
   but not committed are delivered again to the next owner (at-least-once, P3).
3. **Compute** from the revision-R read (step 1), per subscribed topic T: P_T = T's
   partitions sorted numerically; C_T = the members subscribed to T, sorted by
   consumer id. With
   `N = |P_T| / |C_T|` and `M = |P_T| mod |C_T|`, the consumer at index `i` in C_T takes
   a consecutive range of N partitions, plus one more if `i < M`.
4. **Claim:** for each partition in its range, C runs a transaction that succeeds only
   if the owner key **does not exist**, and then writes it with C's member lease.
5. **Conflict:** if any claim fails (a peer has not released yet), C releases everything
   it claimed (without committing, as in step 2), waits a random 100–500 ms, and retries
   **from step 1**: every round re-reads and watches again, so a member with a stale view
   catches up (#16 review). After 10 failed rounds it **closes first** (releases its
   owner keys and revokes its lease, as `close` does, §8), then returns
   `RebalanceFailed`. If it stayed a member, the others would leave its range to it and
   those partitions would go unread.
6. **Resume:** C reads the committed offset (§7) of each owned partition (`None` = never
   committed, so the reset policy applies, §8) and the caller starts fetching.

- Every member runs the same deterministic computation, so once the member set stops
  changing, all claims succeed. The owner key is on the member's lease, so a crashed
  owner never blocks a partition for longer than one TTL.
- *Rejected:* one group leader, elected through an etcd lease key, computes the whole
  assignment and writes it. Others only read their share (modern Kafka: the group
  leader assigns). No claim races, but leader election, leader failover and "assignment
  ready" signalling are extra moving parts.

## 7. Committed offsets

```
/mk/groups/<group>/offsets/<topic>/<p>  ->  next offset to read   (no lease)
```

- Value = **next offset to read** (storage.md §3), so a consumer resumes with
  Fetch(committed), and the stats service computes lag as
  `high_watermark - committed` in messages.
- **Confirms for client.md: committed offset = next offset to read** (the assumption
  stated in storage.md §3 for Track 2's consumer section). `commit` stores last returned
  offset + 1 (§8).
- No lease: committed offsets outlive the consumers that wrote them.
- **Guarded commit (D13), built as `GroupMember::commit` (#17):** a commit is a
  transaction that succeeds only if the owner key `/mk/groups/<G>/owners/<topic>/<p>` is
  **attached to this consumer's lease** (etcd compare on the key's lease). A missing
  owner key also fails the compare. If it fails, C no longer owns the partition: nothing
  is written, `commit` returns `NotOwner`, and the caller rebalances. After a failed
  rebalance closed the member (§6 step 5), `commit` returns `NotOwner`.
- **One `commit()` = one transaction** for all partitions it covers: one lease compare
  and one put per partition, so `NotOwner` is all-or-nothing. At most **128 partitions**
  per commit, etcd's default `--max-txn-ops`; etcd rejects more (or a partition given
  twice) as `Etcd`. An empty commit returns `Ok` without contacting etcd.
  *Rejected:* one transaction per partition (or several transactions for more than
  128): no size limit, but a commit can then half-succeed, and the caller must work out
  which partitions were stored.
- The lease compare and the per-process consumer id (§5) together stop a stale instance
  from committing over the new owner. That instance's lease is gone, or it is a
  different lease.
- The lease compare is verified by Arthur in the #12 review (etcd-client 0.21.1,
  `Compare::lease(key, CompareOp, lease_id)`) and by the etcd tests in #17
  (`crates/client/tests/commit_etcd.rs`).
- A missing offset key means "never committed": the consumer applies its reset policy (§8).
- *Rejected:* plain put without a guard. At-least-once tolerates it, because the new owner
  re-reads from wherever the offset ended up. But a slow stale consumer can move the
  offset **backwards** (duplicates) or **forwards** past messages nobody processed (loss).

## 8. Consumer API (to merge into client.md)

> **Pointer:** decided by D14 (D5, D7 and D8 also apply). This section moves into
> `client.md` (PLAN §6, Arthur); until then it stays here unchanged, and DECISIONS.md
> wins where it differs. A later PR replaces it with a link.
> Implemented on main instead: `group::GroupMember` (join, rebalance, commit(offsets),
> close); no `Consumer` type or assign-mode library yet (`mk consume` and `mk-stats`
> each have their own fetch loop). D5 and D8 settle the fetch and reset points.

This section moves into `client.md` with the D# PR (client.md §1 already leaves
`consumer/` and `group/` to Track 2).

**Group mode** (§5–§7):

```rust
let consumer = Consumer::connect(ConsumerConfig {
    bootstrap: vec!["localhost:9092".into()],
    etcd_endpoints: vec!["localhost:2379".into()],
    group: "archiver".into(),
    topics: vec!["chat".into()],
    ..Default::default()
}).await?;

loop {
    let records = consumer.poll().await?;   // waits for records from owned partitions
    for r in &records { /* r.topic, r.partition, r.offset, r.key, r.value, r.timestamp */ }
    consumer.commit().await?;               // commits everything returned by the last poll
}
consumer.close().await?;                    // release owners, revoke lease; no commit
```

**Assign mode** (no group, no etcd, no commits):

```rust
let reader = Consumer::assign(AssignConfig {
    bootstrap: vec!["localhost:9092".into()],
    topic: "chat".into(),
    partitions: vec![],                     // empty = all partitions of the topic
    start: StartAt::Latest,                 // or StartAt::Earliest
    ..Default::default()
}).await?;
let records = reader.poll().await?;        // same records as group mode; no commit()
```

- **Chat clients read without a group** (proposed, Kafka's `assign()` vs `subscribe()`):
  every chat client must see every message, so it reads the partitions it names from a
  start position, with no etcd access and no commits. It is the group mode's fetch loop
  without §5–§7. chat-tui and the gateway (Track 3, M4) use it.
  *Alt:* one group per chat user (`chat-<user>`): no new mode, and a restart resumes
  where it stopped, but every laptop needs etcd access and `etcd-client`, and offset
  keys stay in etcd for every user who ever joined (no lease, §7).
- **Manual commit after processing** (at-least-once, P3): `commit` stores, for each
  partition, last returned offset + 1 (§7). A crash between `poll` and `commit` means
  those records are delivered again.
  *Alt:* a `Stream` of records with auto-commit on a timer: more idiomatic in async
  Rust, but a timer can commit records that were not processed yet (at-most-once on a
  crash).
- **`close` does not commit.** It releases the owner keys and revokes the lease. A
  caller that wants its last poll kept calls `commit()` before `close()`; otherwise
  those records are delivered again to the next owner.
- **Fetching** (both modes): one Fetch per owned or assigned partition, sent to its
  leader from the shared `Cluster` (client.md §3), on connections separate from any
  producer (client.md §2).
- **Answers protocol Q5 (head-of-line blocking).** Proposed: **one fetch connection per
  owned or assigned partition**, so a long-poll Fetch never waits behind another partition's
  (client.md §2 allows one request in flight per connection). It only needs a dedicated
  `Connection` opened per partition to the leader's address; `conn.rs` does not change.
  *Alt:* one shared connection per broker, with fetches queuing: fewer sockets, but each
  partition's fetch can wait up to `max_wait_ms` behind every other partition on that
  broker.
- **Decoding** (both modes): the consumer handles the partial tail (protocol §6) and checks every message's CRC end
  to end (storage.md §4). It accepts a Fetch response larger than `fetch_max_bytes`:
  the broker always returns at least one whole message (KIP-74, protocol §6), up to
  the broker's max message size.
- **Reset policy** (`auto_offset_reset`): if there is no committed offset, or Fetch returns
  error 1 (e.g. after retention), the consumer asks ListOffsets for `Earliest` (default:
  the archiver and stats need all history) or `Latest` (chat clients that only want new
  messages).
- **Committed offset past the log end** (error 1 with `offset > high_watermark`, e.g. after
  a machine crash truncated the log, storage.md §9): the consumer resets as above and
  **logs a warning** with the partition, the committed offset and the high watermark.
  This is a safety net only: if new messages pass the committed offset before the next
  fetch, the skip is silent. Only fsync before ack (storage Q1, option (A)) prevents it.
- **During a rebalance** `poll` waits. Records already buffered from partitions C no
  longer owns are dropped, because their new owner re-reads them from the committed
  offset.

`ConsumerConfig` (group mode):

| Field | Default | Meaning |
|---|---|---|
| `bootstrap` | (required) | `host:port` list for the Metadata API |
| `etcd_endpoints` | (required) | etcd addresses, for group keys only |
| `group` | (required) | consumer group name |
| `topics` | (required) | subscribed topics |
| `client_id` | `"mk-consumer"` | request header + consumer id prefix (§5); §2 charset |
| `session_ttl` | 10 s | member lease TTL |
| `auto_offset_reset` | `Earliest` | where to start without a valid committed offset |
| `fetch_max_bytes` | 1 MiB | Fetch `max_bytes` per partition |
| `fetch_max_wait` | 500 ms | Fetch `max_wait_ms` |
| `fetch_min_bytes` | 1 | Fetch `min_bytes` |

`AssignConfig` (assign mode): `bootstrap`, `client_id` and the three `fetch_*` fields as
above, plus:

| Field | Default | Meaning |
|---|---|---|
| `topic` | (required) | topic to read |
| `partitions` | empty = all | partitions to read |
| `start` | `Latest` | `Earliest` or `Latest`; also used after error 1 |

**New `ClientError` variants** (shared `error.rs`, contract change request):

| Variant | Meaning | Retriable |
|---|---|---|
| `Etcd(Arc<dyn Error + Send + Sync>)` | etcd request failed or the lease was lost | yes |
| `NotOwner` | guarded commit failed; the partition has a new owner (§7) | no (rebalance) |
| `RebalanceFailed` | claims still failing after 10 rounds (§6) | no |
| `InvalidName` | topic, group or consumer id outside the charset (§2) | no |

- **`Etcd` names no etcd-client type and exists in every build**, with or without the
  `group` feature (§9). `etcd_client::Error` is not `Clone` (it can hold an `io::Error`),
  but client.md §4 needs `ClientError: Clone`; the `Arc` makes it cloneable and keeps
  the cause chain (`source()`) for debugging.
  *Alt:* `Etcd(String)`: simpler, but the original error and its cause chain are lost.
- If `Etcd` existed only with the feature, Cargo's feature unification (e.g. `cargo test`
  at the workspace root builds `mk-client` once, with the feature on) would break an
  exhaustive `match` in a producer-only crate. So the variant is unconditional, and
  `ClientError` is marked **`#[non_exhaustive]`**, so later variants are not a breaking
  change either.

## 9. Former open questions

1. **`etcd-client` in the shared `mk-client` crate: decided (D7).** Group mode needs
   `etcd-client`, but the CLI, chat TUI and gateway do not (they produce, or read in
   assign mode, §8).
   **Chosen:** the `group` Cargo feature in `mk-client` gates **only the `group/`
   module** (with `etcd-client`, `getrandom` and `tracing`); it is off by default. The
   consumer fetch loop (`consumer/`, including assign mode) is in every build, so builds
   without the feature skip `etcd-client` and can still read.
   *Rejected:* a separate `mk-group` crate that depends on `mk-client`. The split is
   clean, but it adds one more crate to the workspace (W2), and the consumer then has to
   use `mk-client`'s shared modules from outside the crate.
