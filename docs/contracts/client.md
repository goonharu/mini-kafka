# Contract: Client API

Status: **decided** 2026-12-06 · Owner: Track 3 (shared files, producer) + Track 2
(consumer, groups) · Decided by: whole group (T1).
The choices below are D6, D7, D10, D13 and D14 in `docs/DECISIONS.md`, implemented in
`crates/client` (`mk-client`). If this file and DECISIONS.md ever disagree, DECISIONS.md
wins. Builds on `docs/contracts/protocol.md` (types from `mk-protocol`); the etcd key
layout the group code uses is in `docs/contracts/etcd-keys.md`.

Each section gives the chosen design, the decision behind it, and the main alternative
we passed on, with the idea behind each. Section 13 marks what is decided but not built
yet (future work).

---

## 1. Crate layout (D7)

One `mk-client` crate for every client.

| File | Owner | Contents |
|---|---|---|
| `lib.rs` | shared | module list, re-exports |
| `conn.rs` | shared | `Connection`: one framed TCP connection to one broker |
| `metadata.rs` | shared | `Cluster`: metadata cache, leader lookup, connections by broker id |
| `error.rs` | shared | `ClientError`, `Result<T>` |
| `producer/` | Track 3 | `Producer`, `ProducerConfig`, `Record`, `RecordMetadata`, `Delivery` |
| `group/` | Track 2 | `GroupMember`, `Membership`, `Assignment`, `GroupWatch`, key helpers |
| `consumer/` | Track 2 | `Consumer` (section 13; future work, not on main) |

- **The `group` Cargo feature gates only `group/`**, and with it `etcd-client`,
  `getrandom` and `tracing`. Producer-only tools (the CLI, the chat app) build without
  it and never link etcd. `tokio` is a normal dependency: the shared connection and the
  producer always need it.
  *Rejected:* a separate `mk-group` crate: a clean split, but one more crate (W2), and
  the group code would use `mk-client`'s shared modules from outside.
  *Rejected:* one crate per client role: shared code (`conn.rs`, `metadata.rs`) would
  need a third crate.

## 2. Connection (`conn.rs`, shared)

```rust
impl Connection {
    async fn connect(addr: &str, client_id: &str) -> Result<Connection>;
    async fn call(&mut self, request: &Request) -> Result<Response>;
}
```

- Framed with `mk_protocol::frame_codec()`. `call` picks the next `correlation_id`,
  sends, reads one response, decodes it with the request's `api_key` and checks the id.
- **One request in flight per connection** (D7). Throughput comes from batching instead
  (Kafka paper: batch to amortise round trips).
  *Rejected:* pipelining (protocol §3 lets the broker answer in order): a writer half
  plus a FIFO of pending replies; more requests per round trip, but more code and harder
  failure handling.
- The caller wraps `call` in its own timeout: a producer wants seconds, a long-poll fetch
  needs more than its `max_wait_ms`.
- **Long-poll Fetches get their own connection, one per partition** (D5), never shared
  with a producer or another partition, so a waiting Fetch cannot block anything else
  (protocol question 5).

## 3. Metadata (`metadata.rs`, shared)

```rust
impl Cluster {
    fn new(bootstrap: Vec<String>, client_id: String, request_timeout: Duration) -> Cluster;
    async fn refresh(&mut self, topics: &[String]) -> Result<()>;
    fn partitions(&self, topic: &str) -> Option<&[PartitionMetadata]>;  // sorted by id
    fn leader(&self, topic: &str, partition: i32) -> Result<i32>;
    fn broker_address(&self, id: i32) -> Option<String>;                // host:port
    async fn connection(&mut self, id: i32) -> Result<&mut Connection>; // shared, per broker
    fn disconnect(&mut self, id: i32);
}
```

- Clients start from a **bootstrap list** of `host:port` and learn partition leaders
  from the Metadata API (protocol §7). Only the group code talks to etcd, and only for
  group keys (D10).
- The cache holds brokers by id and, per topic, each partition's leader.
- **Refresh:** at startup, on a topic not in the cache, on error 3 or 6, and after an I/O
  error or timeout talking to a leader. A refresh tries every known broker, then the
  bootstrap list, and stops at the first answer.
  *Alt:* also refresh on a timer (Kafka `metadata.max.age.ms`, 5 min): catches new
  leaders nobody has failed on yet; one more timer per client.
- A partition with `leader = -1` (its broker is down; partitions are pinned, D12), or
  whose leader is not in the broker list, reads as error 6: retriable after a refresh.
- Requested topics missing from the answer are dropped from the cache (protocol §7:
  missing topics are left out).
- `connection(id)` is the shared connection the producer uses. A consumer opens its own
  `Connection` per partition to `broker_address(leader)` instead (section 2, D5).

## 4. Errors (`error.rs`, shared, D7)

**One `ClientError` for the whole crate**, `Clone` (so one failure can be handed to every
record of a batch) and `#[non_exhaustive]` (so new variants are not a breaking change).

| Variant | Meaning | Retriable |
|---|---|---|
| `Io` | connect / read / write failed | yes |
| `Timeout` | no response within the request timeout | yes |
| `ConnectionClosed` | broker closed the connection | yes |
| `Broker(ErrorCode)` | error code in a response | 3, 6 yes; others no |
| `Encode`, `Decode` | `mk-protocol` codec error | no |
| `CorrelationMismatch` | response id is not the request's id | no |
| `UnexpectedResponse` | response body is for another API | no |
| `NoBrokerAvailable` | no bootstrap or known broker answered | no |
| `UnknownTopic`, `UnknownPartition` | not in metadata after a refresh | no |
| `RecordTooLarge` | one record, encoded whole, exceeds `max_message_bytes` (D6) | no |
| `Closed` | the producer's background task has stopped | no |
| `Etcd` | an etcd request failed or a lease was lost (group code) | yes |
| `NotOwner` | a guarded commit found a partition with a new owner (D13) | no: rebalance |
| `RebalanceFailed` | claims still conflicted after 10 rounds; the member left (D13) | no |
| `InvalidName` | a topic, group or consumer id breaks its naming rule (D9) | no |

- `ClientError::is_retriable()` encodes the last column.
- **`Etcd` holds an `Arc<dyn Error + Send + Sync>`** and exists in every build, with or
  without the `group` feature (D7). `etcd_client::Error` is not `Clone`; the `Arc` keeps
  `ClientError` cloneable and keeps the cause chain. If the variant existed only with
  the feature, Cargo's feature unification (a workspace build turns the feature on once
  for everyone) would break an exhaustive `match` in a producer-only crate.
  *Rejected:* `Etcd(String)`: simpler, but loses the original error.
- *Rejected:* separate `ProducerError` / `ConsumerError` types: each half sees only its
  own cases, but `conn.rs` and `metadata.rs` would need a third type.
- `group/` still returns its own `GroupError`, with exactly the four group variants
  above, until Track 2 swaps it for `ClientError` (Track 2 status file).

## 5. Producer API (Track 3)

```rust
let producer = Producer::connect(ProducerConfig {
    bootstrap: vec!["localhost:9092".into()],
    ..Default::default()
}).await?;

let delivery = producer.send(Record::new("chat", value).with_key(room)).await?; // queued
let meta = delivery.await?;            // acked: meta.partition, meta.offset
producer.flush().await?;               // everything sent so far is acked or failed
```

- **Two-stage send.** `send(record).await` only queues the record (it waits when the queue
  is full: backpressure) and returns a `Delivery`; awaiting the `Delivery` gives the
  partition and offset once the broker has acked it, i.e. once it is on disk (D8). A
  caller can queue many records and await them later, so they share batches.
  *Rejected:* one-stage `send` that waits for the ack: simpler to use, but a caller
  sending in a loop gets one round trip per record and no batching.
- `Producer` is a cheap `Clone` handle to one background task, so several tasks can
  share one producer.
- `Record` builders: `new(topic, value)`, `with_key`, `with_partition`, `with_timestamp`.

## 6. Partitioning (D7)

Order of precedence: `record.partition` if set → hash of `record.key` → round-robin.

- **Key hash = CRC32 (IEEE) of the key bytes, mod the partition count**, indexing the
  topic's partitions in id order. Every client must use the same function, or one key
  would land in two partitions and lose its order. CRC32 is already used for message
  checksums (D2).
  *Rejected:* murmur2 (Kafka's default partitioner): same placement as real Kafka
  clients, but one more hash to implement and test.
- **Keyless records go round-robin** per topic.
  *Alt:* sticky partitioner (Kafka KIP-480): fill one partition's batch before moving
  on; bigger batches, but uneven over short runs.
- The chat app uses the room as the key, so one room's messages share a partition and
  stay in order (P3: order within a partition).
- A topic's partition count never changes after creation (D11), so keys never remap.

## 7. Batching

- Records are encoded straight into a per-partition message set (offset 0, see section 9
  for the timestamp). No second copy at send time.
- A batch is sent when it reaches `batch_bytes` (16 KiB), when its oldest record has
  waited `linger` (5 ms), or on `flush()`. A record bigger than `batch_bytes` goes alone.
- **Size limit** (D6): a record whose whole encoded message, including the 12-byte
  header (`Message::encoded_len`), exceeds `max_message_bytes` (1 MiB, the same deploy
  setting as the brokers') fails with `RecordTooLarge` before anything is sent. One
  Produce request carries at most `max_request_bytes`.
  *Alt:* `linger` 0 (Kafka before 4.0): lowest latency, batches only form under load.
  The chat app sets it for itself (one message at a time).

## 8. Delivery, retries and ordering

- **At-least-once** (P3). On a retriable error the producer refreshes metadata, waits
  `retry_backoff` (100 ms) and sends the same batch again, up to `retries` (5) times;
  then every record in the batch fails with the last error.
- A timeout after the broker already appended means the retry writes the batch twice.
  Accepted: duplicates are allowed under at-least-once.
  *Rejected:* idempotent producer (Kafka KIP-98: producer id + sequence numbers, broker
  drops duplicates): exactly-once per partition, but out of scope (P3).
- **Ordering:** the producer has **one request in flight in total** (D7), so a retry is
  always sent before anything newer for that partition.
  *Alt:* one in flight per broker: more throughput across brokers, still ordered per
  partition (Kafka needs `max.in.flight = 1` for this without idempotence).
- Non-retriable errors (2 CORRUPT_MESSAGE, 10 MESSAGE_TOO_LARGE, -1 UNKNOWN) fail the
  batch's records at once.

## 9. Timestamps (D2)

- The producer sets each message's timestamp: `record.timestamp`, or the current time in
  ms (CreateTime). The broker stores it unchanged, so no CRC is recomputed.
  *Rejected:* broker overwrites it (LogAppendTime): one clock for the whole log, but the
  broker must recompute every CRC.

## 10. Lifecycle

- `Producer::connect` fetches metadata before returning, so a bad bootstrap list fails at
  once (`NoBrokerAvailable`) instead of on the first send.
- When the last `Producer` handle is dropped, the background task sends everything still
  queued, then stops. Must run inside a tokio runtime.
- A record for a topic that does not exist fails with `UnknownTopic` after one metadata
  refresh: topics are created explicitly with CreateTopic (D11), never on produce.

## 11. Producer config

| Field | Default | Meaning |
|---|---|---|
| `bootstrap` | (required) | `host:port` list to fetch metadata from |
| `client_id` | `"mk-producer"` | sent in every request header |
| `batch_bytes` | 16 KiB | send a partition's batch once it is this big |
| `linger` | 5 ms | longest a record waits for its batch to fill |
| `max_message_bytes` | 1 MiB | largest single message, header included (D6) |
| `max_request_bytes` | 1 MiB | largest message set in one Produce request |
| `retries` | 5 | resends of a batch after a retriable error |
| `retry_backoff` | 100 ms | wait before each resend |
| `request_timeout` | 30 s | longest wait for one response (and one connect) |
| `queue_capacity` | 10 000 | records queued before `send` waits |

## 12. Consumer groups (`group/`, Track 2; D10, D13)

Built on main, behind the `group` feature. The etcd keys are in `etcd-keys.md` §2–§7.

```rust
let mut member = GroupMember::join(etcd, "stats", "stats-1", &["chat"], SESSION_TTL).await?;
loop {
    let (assignment, mut watch) = member.rebalance().await?;  // Algorithm 1
    // fetch assignment.partitions, each from `committed` (or the reset policy) ...
    member.commit(&offsets).await?;   // guarded: NotOwner if a partition moved
    // ... until watch.changed() fires, then rebalance again
}
member.close().await?;                // leave: revoke the lease; does not commit
```

- **Membership** (`Membership`): a member key, create-only, on a 10 s lease
  (`SESSION_TTL`), kept alive every TTL/3. A lost lease is signalled
  (`lost_signal`); `close` revokes the lease, which deletes the member and every owner
  key it holds at once.
- **Algorithm 1 of the Kafka paper** (`rebalance`, D13): each round reads members and
  partitions at one etcd revision R and watches from R + 1, releases its owner keys,
  computes its range (`assign_range`), and claims with create-only owner keys on its
  lease. On a conflict it backs off for a random time and retries from the read; after
  10 failed rounds it leaves the group (`RebalanceFailed`). The result is an
  `Assignment` (owned partitions with their committed offsets) plus a `GroupWatch`
  whose `changed()` fires when members or partitions change.
  *Rejected:* an elected group leader assigning everything (modern Kafka): fewer
  conflicts, but a leader election and an assignment protocol to build.
- **Guarded commits** (`commit`, D13): one etcd transaction per call stores, for each
  partition, the **next offset to read** (D3), but only if every owner key is still on
  this member's lease; otherwise nothing is written and the call returns `NotOwner`.
  *Rejected:* unguarded commits: a member that lost a partition could overwrite the new
  owner's progress.
- `close` does **not** commit: a caller that wants its last records kept commits first.

## 13. Consumer API (D14)

**Future work: there is no `Consumer` type on main.** The semantics below are decided
(D5, D8, D14), but the API sketch is not built, and nothing depends on it for the demo.
What exists instead:

- **Group mode:** apps use `group::GroupMember` directly (section 12) and run their own
  fetch loop. `apps/stats` (#27) does: one reader per owned partition, commit on a
  timer and before each rebalance.
- **Assign mode:** `PartitionReader` reads one partition on its own connection with
  long-poll Fetch. It lives in the CLI crate for now (`crates/cli/src/consume.rs`,
  public as `mk_cli::consume::PartitionReader`): `mk consume` runs one per partition,
  and the chat app (#25) runs one for its room's partition. Moving it into `mk-client`
  is future work.

Both fetch loops follow the partial-tail, CRC and reset rules below. Moving them into
one `Consumer` in `mk-client` is the follow-up after the deadline.

**Group mode:**

```rust
let consumer = Consumer::connect(ConsumerConfig {
    bootstrap: vec!["localhost:9092".into()],
    etcd_endpoints: vec!["localhost:2379".into()],
    group: "stats".into(),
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

- **Assign mode for chat clients** (D14; Kafka's `assign()` vs `subscribe()`): every
  chat client must see every message of its room, so it reads the partitions it names
  from a start position, with no etcd access and no commits.
  *Rejected:* one consumer group per chat user: no new mode, but every laptop needs etcd
  access, and offset keys pile up in etcd for every user who ever joined.
- **Manual commit after processing** (at-least-once, P3): `commit` stores, for each
  partition, last returned offset + 1 (D3). A crash between `poll` and `commit` means
  those records are delivered again.
  *Rejected:* auto-commit on a timer: can commit records not yet processed (at-most-once
  on a crash).
- **Fetching** (both modes): one long-poll Fetch per owned or assigned partition, each
  on its own connection to the partition's leader (D5, section 2).
- **Decoding** (both modes): the consumer drops a partial last message and checks every
  CRC (protocol §6, D2). It accepts a response larger than `fetch_max_bytes`, because the
  broker always returns at least one whole message (D5).
- **Reset policy** (`Earliest` / `Latest`, D14): with no committed offset, or on error 1,
  the consumer asks ListOffsets for the earliest offset (stats: all history) or the
  latest (chat: only new messages).
- **Committed offset past the log end** (error 1 with `offset > high_watermark`): the
  consumer resets as above and **logs a warning** with the partition, the committed
  offset and the high watermark. With fsync before ack (D8) this should not happen; it
  is a safety net.
- **During a rebalance** `poll` waits. Records already buffered from partitions no longer
  owned are dropped; their new owner re-reads them from the committed offset.

`ConsumerConfig` (group mode):

| Field | Default | Meaning |
|---|---|---|
| `bootstrap` | (required) | `host:port` list for the Metadata API |
| `etcd_endpoints` | (required) | etcd addresses, for group keys only (D10) |
| `group` | (required) | consumer group name |
| `topics` | (required) | subscribed topics |
| `client_id` | `"mk-consumer"` | request header + consumer id prefix (`etcd-keys.md` §5) |
| `session_ttl` | 10 s | member lease TTL |
| `auto_offset_reset` | `Earliest` | where to start without a valid committed offset |
| `fetch_max_bytes` | 1 MiB | Fetch `max_bytes` per partition |
| `fetch_max_wait` | 500 ms | Fetch `max_wait_ms` |
| `fetch_min_bytes` | 1 | Fetch `min_bytes` |

`AssignConfig` (assign mode): `bootstrap`, `client_id` and the three `fetch_*` fields as
above, plus `topic` (required), `partitions` (empty = all) and `start` (`Latest` by
default; also used after error 1).

## 14. Answered questions

The M0 draft left four questions open. Each is now answered by a decision.

1. **Topic creation:** explicit, with the CreateTopic API (D11). The producer fails a
   record with `UnknownTopic` after one metadata refresh; nothing is auto-created.
2. **Pipelining in `conn.rs`:** no. One request in flight per connection (D7), and the
   consumer opens one fetch connection per partition instead (D5).
3. **One error type or one per half:** one `ClientError` (D7), including the group
   variants.
4. **Who caps message size:** one `max_message_bytes` deploy setting (1 MiB) shared by
   broker, storage and producer, measuring the whole message including its 12-byte
   header (D6).
