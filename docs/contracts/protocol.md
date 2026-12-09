# Contract: Wire Protocol

Status: **decided** 2026-12-06 · Owner: Track 3 (Arthur) · Decided by: whole group (T1).
The choices below are D1–D6 and D8–D12 in `docs/DECISIONS.md`, implemented in
`crates/protocol` (`mk-protocol`). If this file and DECISIONS.md ever disagree,
DECISIONS.md wins.

Each section gives the chosen design, the decision behind it, and the main alternative
we passed on, with the idea behind each.

---

## 1. Framing (D1)

```
frame = length:u32  payload[length]
```

- `length` counts the payload only, not its own 4 bytes. Max frame: 16 MiB (16 777 216,
  `MAX_FRAME_LEN`).
- A frame over the max is a protocol error: the receiver closes the connection.
- `frame_codec()` is `tokio_util::codec::LengthDelimitedCodec` with these settings
  (big-endian u32, length excludes itself, 16 MiB max).
- *Alt:* varint length prefix (protobuf, Kafka flexible versions): saves 1–3 bytes per
  frame, costs more parsing code.

## 2. Primitive types (D1)

Byte order: **big-endian** (network byte order, as in Kafka's wire protocol).
*Alt:* little-endian: native on x86/ARM, no byte swaps, but unusual on the wire and
harder to read in Wireshark hex dumps.

| Type | Encoding |
|---|---|
| `i8 u8 i16 u16 i32 u32 i64` | fixed width, big-endian, two's complement for signed |
| `string` | `u16` length + UTF-8 bytes (not nullable) |
| `bytes` | `i32` length + raw bytes; length `-1` = null, `0` = empty |
| `array<T>` | `u32` count + `count` × `T` (not nullable) |

*Alt:* varint / "compact" lengths (Kafka KIP-482): smaller, but every field needs a
variable-length decoder.

## 3. Request and response headers (D1)

```
request  = api_key:u16  api_version:u16  correlation_id:u32  client_id:string  body
response = correlation_id:u32  body
```

| api_key | API | (same numbers as Kafka) |
|---|---|---|
| 0 | Produce | |
| 1 | Fetch | |
| 2 | ListOffsets | |
| 3 | Metadata | |
| 19 | CreateTopic | |

- The response does not repeat `api_key`; the client knows it from its own request.
- **Ordering:** the broker answers the requests on one connection in the order they
  arrived; `correlation_id` is a sanity check (Kafka does the same).
- The protocol allows pipelining, but `mk-client` keeps **one request in flight per
  connection** (D7), and long-poll Fetches get **their own connection, one per
  partition** (D5). A waiting Fetch therefore never holds up another request
  (question 5).
- *Alt:* out-of-order responses matched by `correlation_id` (HTTP/2-style multiplexing):
  several long-poll fetches could share a connection, but the broker needs a task per
  request and the client a pending-request map. Separate connections give the same
  result with neither.

## 4. Message format and CRC (D2)

Kafka message-set style, Kafka's **magic v1** layout (v0 + timestamp; no compression).

```
message =
  offset      i64     assigned by the broker (D3)
  size        i32     bytes after this field (crc32 .. value)
  crc32       u32     CRC32 (IEEE) over magic .. value
  magic       u8      1
  attributes  u8      0 (reserved, e.g. compression later)
  timestamp   i64     ms since Unix epoch, set by the producer (CreateTime)
  key         bytes
  value       bytes
```

- `offset` + `size` are 12 bytes (`LOG_OVERHEAD`); `size` is at least 22
  (`MIN_MESSAGE_SIZE`: crc32, magic, attributes, timestamp and the two length fields),
  so the smallest message is 34 bytes.
- **CRC covers everything after the `crc32` field** (`magic` .. `value`). `offset` is
  outside the CRC, so the broker can write the offset without recomputing it.
- CRC algorithm: **CRC32 IEEE** (`crc32fast`, SIMD-accelerated).
  *Alt:* CRC32C (Castagnoli; used by Kafka v2 batches, SSE4.2 instruction): slightly
  better error detection, but `crc32fast` is already fast enough here.
- **`magic` is 1**, Kafka's number for the layout with a timestamp; any other value,
  or non-zero `attributes`, is a corrupt message. *Rejected:* magic 0, which Kafka
  uses for the layout without a timestamp.
- **Timestamp = CreateTime:** the producer sets it and the broker stores it unchanged.
  *Rejected:* broker-set LogAppendTime, which would force a CRC recompute on every
  produce, since `timestamp` is under the CRC.

**Message set** = messages concatenated, no header and no count; its length comes from
the enclosing `bytes` field.

- **Offsets are logical** (D3): 0, 1, 2, … per partition. A committed offset is the
  next offset to read. *Rejected:* byte offsets (Kafka paper, 2011): no consecutive
  numbering, lag cannot be counted in messages, and a wrong offset reads garbage.
- Producers send every `offset` as 0; the broker ignores what is there. It checks every
  message in the set (CRC, `size`, `magic`, `attributes`; a set that ends in a partial
  message is corrupt too), and only if all pass writes consecutive offsets into the
  `offset` fields (`assign_offsets`) and appends the set as-is (Kafka paper: the broker
  owns the log position).
- **Stored format = wire format** (D4): a `.log` file is the produced message sets with
  offsets written in, so Fetch can send any range that starts on a message boundary
  unchanged (section 6). Storage calls `assign_offsets` inside `Log::append`, under the
  partition's writer lock; it returns each message's byte range in the set, so storage
  builds its index without parsing the set twice.
- **Size limit** (D6): one `max_message_bytes` (1 MiB, one deploy setting shared by
  broker, storage and producer) measures the **whole message including its 12-byte
  header** (`Message::encoded_len`). A bigger message gets error 10.
- *Alt:* Kafka v2 RecordBatch (KIP-98): one header with base offset + one CRC per batch,
  delta-encoded records. Smaller and faster, but much more format to build.

## 5. Produce (api_key 0)

```
request:  topic:string  partition:i32  message_set:bytes
response: error:i16  base_offset:i64
```

- `base_offset` = offset given to the first message; `-1` on error.
- **An ack means "on disk"** (D8): the broker replies only after the set is appended,
  the segment is fsynced (`sync_data`) and the new high watermark is published. Offsets
  therefore never go backwards after a crash. No replication, so no `acks` setting.
  The cost is one fsync per Produce request, which the producer's batching spreads out.
  *Rejected:* fsync on a 1 s timer, or exposing only flushed messages (Kafka paper):
  both lose acked messages in a machine crash.
- Errors: 2 (corrupt set), 10 (message too large), 3 or 6 (wrong partition or broker),
  -1 (unexpected, e.g. a disk error).
- *Alt:* Kafka's nested `topics[partitions[]]` request: one round trip for many
  partitions, but nested per-partition errors. Our producer batches per partition
  instead.

## 6. Fetch (api_key 1, D5)

```
request:  topic:string  partition:i32  offset:i64
          max_bytes:i32  max_wait_ms:i32  min_bytes:i32
response: error:i16  high_watermark:i64  message_set:bytes   <- always last
```

- Pull model (Kafka paper). The broker answers once `min_bytes` are available or
  `max_wait_ms` has passed (long-poll).
- `high_watermark` = offset of the next message to be written (no replication, so this
  is the log end).
- **`message_set` is last** so the broker can write the frame length and header
  (`FetchResponse::encode_frame_prefix`), then `sendfile()` the byte range straight
  from the segment file (Kafka paper: zero-copy). Stored format = wire format (D4)
  makes this possible. Until sendfile lands (a stretch item, W6) the broker copies the
  range with `pread`; the bytes on the wire are the same.
- **Partial tail:** the broker cuts at `max_bytes` without parsing, so the set may end
  in a truncated message. The client decodes while `remaining >= 12 + size`, drops the
  rest (`decode_message_set`), and next fetches from the last whole message's offset
  + 1. *Rejected:* the broker trimming to a message boundary: a cleaner client, but
  the broker must find the last boundary on every fetch.
- **At least one whole message** (Kafka KIP-74): if the first message alone is bigger
  than `max_bytes`, the broker returns all of it anyway, so a response may exceed
  `max_bytes`, by at most `max_message_bytes`. *Rejected:* the client retrying with a
  bigger `max_bytes` (old Kafka consumer): one extra round trip per big message.
- **Connections:** long-poll Fetches use their own connection, and a consumer opens one
  fetch connection per partition (section 3).
- `offset` below the earliest or above `high_watermark` -> error 1. `offset ==
  high_watermark` -> wait, then possibly return an empty set. A consumer whose
  committed offset is past the log end resets with a warning (D8, a safety net).
- A negative `max_bytes` is a malformed request: the broker closes the connection.

## 7. Metadata (api_key 3)

```
request:  topics:array<string>                       empty = all topics
response: brokers:array<{ id:i32  host:string  port:u16 }>
          topics:array<{ name:string  partitions:array<{ id:i32  leader:i32 }> }>
```

- Any broker can answer; it reads brokers and partition leaders from etcd (D10, key
  layout in `etcd-keys.md`). `brokers` lists the live brokers, each with the
  `host:port` it advertises (D12, `advertised_addr`).
- `leader` is a broker `id`, `-1` if the partition currently has no leader.
  **Partitions are pinned** (D12): while a partition's broker is down (its lease has
  expired), the partition reports `leader = -1`; no other broker takes it over.
- A requested topic that does not exist is **left out** of the response (D1,
  question 9).
- Clients bootstrap from any broker, then connect to each leader; they refresh metadata
  on error 3 or 6.
- *Rejected:* clients read etcd themselves (D10): one API fewer, but every client (CLI,
  chat, stats) would need etcd access and the key layout. Consumers use etcd for group
  keys only (D13).

## 8. ListOffsets (api_key 2)

```
request:  topic:string  partition:i32  time:i64      -1 = latest, -2 = earliest
response: error:i16  offset:i64
```

- latest = `high_watermark`; earliest = first offset still on disk (0 while retention
  is cut, W6). Offsets are logical (D3).
- Other `time` values are not supported in v0 (would need a time index) -> error -1.
- `error` is included so the broker can answer 3 or 6.
- *Alt:* fold into Fetch (`offset` -1/-2 means latest/earliest): one API fewer, but
  Fetch semantics get muddier.

## 9. Error codes (D1)

Same numbers and names as Kafka, so Kafka's docs work as a reference.

| Code | Name | Returned by |
|---|---|---|
| 0 | NONE | all |
| -1 | UNKNOWN | all: unexpected broker error (disk, etcd); unsupported ListOffsets `time` |
| 1 | OFFSET_OUT_OF_RANGE | Fetch |
| 2 | CORRUPT_MESSAGE | Produce: CRC mismatch, bad `size`, `magic` or `attributes`, partial message at the end |
| 3 | UNKNOWN_TOPIC_OR_PARTITION | Produce, Fetch, ListOffsets |
| 6 | NOT_LEADER_FOR_PARTITION | Produce, Fetch, ListOffsets |
| 10 | MESSAGE_TOO_LARGE | Produce: a message above `max_message_bytes` (D6) |
| 17 | INVALID_TOPIC_EXCEPTION | CreateTopic: bad topic name (section 11, D9) |
| 36 | TOPIC_ALREADY_EXISTS | CreateTopic (D11) |
| 37 | INVALID_PARTITIONS | CreateTopic: `partitions` < 1 or > 128 (D11) |

- Protocol errors (frame too large, malformed request, unknown `api_key`/`api_version`)
  have no code: the broker closes the connection.
- *Alt:* our own dense numbering 0..n: tidier, but loses the Kafka cross-reference.

## 10. Versioning (D1)

- Every API is **v0**. The broker rejects any `(api_key, api_version)` it does not know
  by **closing the connection** (question 8). *Rejected:* an UNSUPPORTED_VERSION (Kafka
  code 35) response, which needs a body shape every version of an API agrees on.
- Any change to a request or response layout = new version of that API + a new D#.
  Fixed-layout binary has no field tags, so nothing can be added "compatibly" (DDIA,
  Encoding and Evolution: unlike protobuf/Thrift field tags).
- The message format is versioned separately by `magic` (section 4).
- *Alt:* an ApiVersions API (Kafka KIP-35) so clients can negotiate. Useful once a second
  version exists; not needed for v0.

## 11. CreateTopic (api_key 19, D11)

```
request:  topic:string  partitions:i32
response: error:i16
```

- Any broker can answer. It checks the request, places the partitions **round-robin
  over the live brokers from a random start**, and writes every partition key in one
  etcd transaction that succeeds only if the topic does not exist yet (`etcd-keys.md`
  §4). No controller is needed: if two clients create the same topic at once, etcd lets
  exactly one transaction succeed and the other client gets error 36 (DDIA ch. 9:
  compare-and-set on a linearizable store). Placement never changes after creation
  (D12, pinned partitions).
- Checks, in this order, so a bad request never reaches etcd
  (`CreateTopicRequest::validate`):
  - `topic` empty, longer than 200 characters, `.` or `..`, or with a character
    outside **lowercase** `[a-z0-9._-]` -> error 17 (D9). Lowercase only, so `Chat` and
    `chat` can never be two topics whose directories collide on a case-insensitive disk
    (macOS). 200 keeps the storage directory `<topic>-<partition>` under ext4's
    255-byte name limit. Kafka refuses `.` and `..` too; other names with dots, such as
    `chat.v2`, are fine. (Group names and consumer ids keep `[A-Za-z0-9._-]`; they are
    not part of this protocol.)
  - `partitions` < 1 or > 128 -> error 37. 128 is etcd's default `--max-txn-ops`: the
    transaction writes one key per partition, and etcd refuses a transaction with more
    operations than that.
  - The topic already exists (the transaction's compare fails) -> error 36.
  - etcd returns an error or cannot be reached -> error -1.
- Error 0 means the topic's keys are committed in etcd. A broker that caches etcd state
  may see the new topic a moment later, so a request sent right away can still get
  error 3 (or a Metadata response without the topic); clients refresh metadata and
  retry, as for any error 3 (section 7). DDIA ch. 5: no read-your-writes guarantee
  through a cache that lags behind the store.
- A retry after a lost response can get error 36 for the topic its first try created,
  so a client that only needs the topic to exist (e.g. `mk create --if-not-exists`, or
  the chat app at startup) treats 36 as success.
- *Rejected:* auto-create on first produce (typos create topics, and the partition
  count is a broker default); `mk` writing etcd directly (every tool needs etcd access
  and the key layout).
- *Alt:* Kafka's CreateTopics (KIP-4): a `topics` array, each with replication settings,
  and a per-topic `error`. Many topics per round trip, but nested errors; we have no
  replication (P3), and `mk` creates one topic per command.

## 12. Answered questions

The M0 draft left nine questions open. Each is now answered by a decision. The numbers
stay as they were, because code comments and the other contracts refer to them.

1. **Logical vs byte offsets:** logical, 0, 1, 2, … per partition (D3, section 4).
2. **Stored format = wire format:** yes, so Fetch can sendfile (D4, sections 4 and 6).
3. **Consumers use etcd directly for groups and committed offsets:** yes, for group
   keys only (members, owners, committed offsets). Partition leaders come from Metadata,
   so this protocol has no group APIs (D10, D13; Kafka paper: consumers coordinate
   through ZooKeeper).
4. **Topic creation:** a CreateTopic API, api_key 19, with Kafka's codes 17, 36 and 37
   (D11, section 11). Rejected: auto-create on produce; `mk` writing etcd.
5. **Head-of-line blocking from in-order responses:** long-poll Fetches use their own
   connection, one per partition (D5), and one request is in flight per connection
   (D7). Rejected: out-of-order responses (section 3).
6. **First message bigger than `max_bytes`:** the broker always returns at least one
   whole message (D5, Kafka KIP-74), so a response may exceed `max_bytes` (section 6).
   Rejected: the client retrying with a bigger `max_bytes`.
7. **Timestamp source:** CreateTime, set by the producer and stored unchanged, so no
   CRC is recomputed (D2, section 4).
8. **Rejecting unknown versions:** close the connection (D1, section 10).
9. **Metadata for a requested topic that does not exist:** left out of the response
   (D1, section 7).
