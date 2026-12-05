# Contract: Client API (proposal, producer half)

Status: **draft for M0**, not decided · Owner: Track 3 (producer) + Track 2 (consumer,
groups) · Decided by: whole group (T1).
Once agreed, each choice below becomes a D# in `docs/DECISIONS.md` and is implemented in
`crates/client`.

This draft covers the **shared pieces** the producer needs (connection, metadata, errors)
and the **producer** itself. The consumer and group sections are Track 2's to add.
Builds on `docs/contracts/protocol.md` (types from `mk-protocol`).

Every section gives the **proposed** choice and one **alternative**, with the idea behind it.

---

## 1. Crate layout

| File | Owner | Contents |
|---|---|---|
| `lib.rs` | shared | module list, re-exports |
| `conn.rs` | shared | `Connection`: one framed TCP connection to one broker |
| `metadata.rs` | shared | `Cluster`: metadata cache, leader lookup, connections by broker id |
| `error.rs` | shared | `ClientError`, `Result<T>` |
| `producer/` | Track 3 | `Producer`, `ProducerConfig`, `Record`, `RecordMetadata`, `Delivery` |
| `consumer/`, `group/` | Track 2 | (Track 2 to propose) |

Until this contract is decided, the producer keeps private copies of the connection,
metadata and error code inside `producer/`; they move to the shared files once agreed.

## 2. Connection (`conn.rs`, shared)

```rust
impl Connection {
    async fn connect(addr: &str, client_id: &str) -> Result<Connection>;
    async fn call(&mut self, request: &Request) -> Result<Response>;
}
```

- Framed with `mk_protocol::frame_codec()`. `call` picks the next `correlation_id`,
  sends, reads one response, decodes it with the request's `api_key` and checks the id.
- **One request in flight per connection.** Throughput comes from batching instead (Kafka
  paper: batch to amortise round trips).
  *Alt:* pipelining (protocol §3 lets the broker answer in order): a writer half plus a
  FIFO of pending replies; more requests per round trip, more code and harder failure
  handling.
- The caller wraps `call` in its own timeout: a producer wants seconds, a long-poll fetch
  needs more than its `max_wait_ms`.
- Producer and consumer never share a connection, so a long-poll Fetch cannot block a
  Produce (protocol open question 5).

## 3. Metadata (`metadata.rs`, shared)

- Clients start from a **bootstrap list** of `host:port` and learn everything else from
  the Metadata API (protocol §7); they never read etcd.
- The cache holds brokers by id and, per topic, each partition's leader.
- **Refresh:** at startup, on a topic not in the cache, on error 3 or 6, and after an I/O
  error or timeout talking to a leader. A refresh tries every known broker, then the
  bootstrap list, and stops at the first answer.
  *Alt:* also refresh on a timer (Kafka `metadata.max.age.ms`, 5 min): catches new
  partitions and leaders nobody has failed on yet; one more timer per client.
- Requested topics missing from the answer are dropped from the cache (protocol open
  question 9: missing topics are omitted).

## 4. Errors (`error.rs`, shared)

One enum for the whole crate, `Clone` so one failure can be handed to every record of a
batch:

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
| `RecordTooLarge` | one record exceeds `max_request_bytes` | no |
| `Closed` | the producer's background task has stopped | no |

`ClientError::is_retriable()` encodes the last column.
*Alt:* separate `ProducerError` / `ConsumerError` types: each half only sees its own
cases, but shared code (`conn.rs`, `metadata.rs`) then needs a third type.

## 5. Producer API (Track 3)

```rust
let producer = Producer::connect(ProducerConfig {
    bootstrap: vec!["localhost:9092".into()],
    ..Default::default()
}).await?;

let delivery = producer.send(Record::new("chat", value).with_key(room_id)).await?; // queued
let meta = delivery.await?;            // acked: meta.partition, meta.offset
producer.flush().await?;               // everything sent so far is acked or failed
```

- **Two-stage send.** `send(record).await` only queues the record (it waits when the queue
  is full: backpressure) and returns a `Delivery`; awaiting the `Delivery` gives the
  partition and offset once the broker has acked it. A caller can queue many records and
  await them later, so they share batches.
  *Alt:* one-stage `send` that waits for the ack: simpler to use, but a caller sending in
  a loop gets one round trip per record and no batching.
- `Producer` is a cheap `Clone` handle to one background task, so the chat TUI, gateway
  and CLI can share one producer across tasks.

## 6. Partitioning

Order of precedence: `record.partition` if set → hash of `record.key` → round-robin.

- **Key hash = CRC32 (IEEE) of the key bytes, mod the partition count.** Every client must
  use the same function, or one key would land in two partitions and lose its order.
  CRC32 is already in `mk-protocol` for message checksums.
  *Alt:* murmur2 (Kafka's default partitioner): same placement as real Kafka clients,
  but one more hash to implement and test.
- **Keyless records go round-robin** per topic.
  *Alt:* sticky partitioner (Kafka KIP-480): fill one partition's batch before moving
  on; bigger batches, but uneven over short runs.
- Chat uses the room id as key, so one room's messages share a partition and stay in
  order (P3: order within a partition).
- Changing a topic's partition count would remap keys; v0 never changes it after creation.

## 7. Batching

- Records are encoded straight into a per-partition message set (offset 0, see §9 for the
  timestamp). No second copy at send time.
- A batch is sent when it reaches `batch_bytes` (16 KiB), when its oldest record has
  waited `linger` (5 ms), or on `flush()`. A record bigger than `batch_bytes` goes alone;
  one bigger than `max_request_bytes` (1 MiB) fails with `RecordTooLarge`.
  *Alt:* `linger` 0 (Kafka before 4.0): lowest latency, batches only form under load.

## 8. Delivery, retries and ordering

- **At-least-once** (P3). On a retriable error the producer refreshes metadata, waits
  `retry_backoff` (100 ms) and sends the same batch again, up to `retries` (5) times;
  then every record in the batch fails with the last error.
- A timeout after the broker already appended means the retry writes the batch twice.
  Accepted: duplicates are allowed under at-least-once.
  *Alt:* idempotent producer (Kafka KIP-98: producer id + sequence numbers, broker drops
  duplicates): exactly-once per partition, but out of scope (P3).
- **Ordering:** the v0 producer has **one request in flight in total**, so a retry is
  always sent before anything newer for that partition.
  *Alt:* one in flight per broker: more throughput across brokers, still ordered per
  partition (Kafka needs `max.in.flight = 1` for this without idempotence).
- Non-retriable errors (2 CORRUPT_MESSAGE, 10 MESSAGE_TOO_LARGE, -1 UNKNOWN) fail the
  batch's records at once.

## 9. Timestamps

- The producer sets each message's timestamp: `record.timestamp`, or the current time in
  ms. This proposes "producer sets it" (CreateTime) for protocol open question 7.
  *Alt:* broker overwrites it (LogAppendTime): one clock for the whole log, but the broker
  must recompute every CRC and the sendfile-friendly produce path gets slower.

## 10. Lifecycle

- `Producer::connect` fetches metadata before returning, so a bad bootstrap list fails at
  once instead of on the first send.
- When the last `Producer` handle is dropped, the background task sends everything still
  queued, then stops. Must run inside a tokio runtime.

## 11. Producer config

| Field | Default | Meaning |
|---|---|---|
| `bootstrap` | (required) | `host:port` list to fetch metadata from |
| `client_id` | `"mk-producer"` | sent in every request header |
| `batch_bytes` | 16 KiB | send a partition's batch once it is this big |
| `linger` | 5 ms | longest a record waits for its batch to fill |
| `max_request_bytes` | 1 MiB | largest message set in one Produce request |
| `retries` | 5 | resends of a batch after a retriable error |
| `retry_backoff` | 100 ms | wait before each resend |
| `request_timeout` | 30 s | longest wait for one response |
| `queue_capacity` | 10 000 | records queued before `send` waits |

## 12. Open questions

1. **Topic creation** (protocol open question 4). The producer fails a record with
   `UnknownTopic` after one metadata refresh. With auto-create on first produce, it would
   instead send to partition 0 and need the broker's default partition count.
2. **Pipelining in `conn.rs`.** The consumer may want it for fetches to several partitions
   on one broker; deciding now avoids changing a shared file later.
3. **One error type** (§4) or one per half.
4. **Who caps message size.** The broker's max message size (error 10) and the producer's
   `max_request_bytes` should agree; set both from one deploy setting?
