# Contract: Wire Protocol (proposal)

Status: **draft for M0**, not decided · Owner: Track 3 (Arthur) · Decided by: whole group (T1).
Once agreed, each choice below becomes a D# in `docs/DECISIONS.md` and is implemented in
`crates/protocol`.

Every section gives the **proposed** choice and one **alternative**, with the idea behind it.

---

## 1. Framing

```
frame = length:u32  payload[length]
```

- `length` counts the payload only, not its own 4 bytes. Max frame: 16 MiB (16 777 216).
- A frame over the max is a protocol error: the receiver closes the connection.
- Maps directly onto `tokio_util::codec::LengthDelimitedCodec` (big-endian u32, length
  excludes itself, configurable max).
- *Alt:* varint length prefix (protobuf, Kafka flexible versions): saves 1–3 bytes per
  frame, costs more parsing code.

## 2. Primitive types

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

## 3. Request and response headers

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
  arrived. The client may pipeline; `correlation_id` is a sanity check (Kafka does the same).
- *Alt:* out-of-order responses matched by `correlation_id` (HTTP/2-style multiplexing):
  lets several long-poll fetches share a connection, but needs a per-request task on the
  broker and a pending-request map in the client. See open question 5.

## 4. Message format and CRC

Kafka message-set style (Kafka magic v1 layout: v0 + timestamp; no compression).

```
message =
  offset      i64     assigned by the broker
  size        i32     bytes after this field (crc .. value)
  crc32       u32     CRC over magic .. value
  magic       u8      0
  attributes  u8      0 (reserved, e.g. compression later)
  timestamp   i64     ms since Unix epoch (see open question 7)
  key         bytes
  value       bytes
```

- Fixed overhead: 12 bytes (`offset`, `size`) + 22 bytes minimum for `size`.
- **CRC covers everything after the `crc32` field** (`magic` .. `value`). `offset` is
  outside the CRC, so the broker can write the offset without recomputing it.
- CRC algorithm: **CRC32 IEEE** (`crc32fast`, SIMD-accelerated).
  *Alt:* CRC32C (Castagnoli; used by Kafka v2 batches, SSE4.2 instruction): slightly
  better error detection, but `crc32fast` is already fast enough here.

**Message set** = messages concatenated, no header and no count; its length comes from
the enclosing `bytes` field.

- Producer sends every `offset` as 0. The broker checks each CRC (error 2), assigns
  consecutive offsets, writes them into the `offset` fields and appends (Kafka paper:
  the broker owns the log position).
- *Alt:* Kafka v2 RecordBatch (KIP-98): one header with base offset + one CRC per batch,
  delta-encoded records. Smaller and faster, but much more format to build.

## 5. Produce (api_key 0)

```
request:  topic:string  partition:i32  message_set:bytes
response: error:i16  base_offset:i64
```

- `base_offset` = offset given to the first message; `-1` on error.
- The broker replies after appending to its local log (no replication, so no `acks`).
- *Alt:* Kafka's nested `topics[partitions[]]` request: one round trip for many
  partitions, but nested per-partition errors. Our producer can pipeline instead.

## 6. Fetch (api_key 1)

```
request:  topic:string  partition:i32  offset:i64
          max_bytes:i32  max_wait_ms:i32  min_bytes:i32
response: error:i16  high_watermark:i64  message_set:bytes   <- always last
```

- Pull model (Kafka paper). The broker answers once `min_bytes` are available or
  `max_wait_ms` has passed (long-poll).
- `high_watermark` = offset of the next message to be written (no replication, so this
  is the log end).
- **`message_set` is last** so the broker can `write()` the frame length and header,
  then `sendfile()` the byte range straight from the segment file (Kafka paper:
  zero-copy). This needs stored format = wire format (open question 2).
- **Partial tail:** the broker cuts at `max_bytes` without parsing, so the set may end
  in a truncated message. The client decodes while `remaining >= 12 + size`, drops the
  rest, and next fetches from the last whole message's offset + 1.
  *Alt:* broker trims to a message boundary using its index: cleaner client, more broker
  work per fetch.
- **A response may exceed `max_bytes`** (proposed answer to open question 6,
  `storage.md` §7): if the first message alone is bigger than `max_bytes`, the broker
  returns all of it anyway (Kafka KIP-74), but never more than `max_message_bytes` plus
  headers. Clients decode it as usual.
- `offset` below the earliest or above `high_watermark` -> error 1. `offset ==
  high_watermark` -> wait, then possibly return an empty set.

## 7. Metadata (api_key 3)

```
request:  topics:array<string>                       empty = all topics
response: brokers:array<{ id:i32  host:string  port:u16 }>
          topics:array<{ name:string  partitions:array<{ id:i32  leader:i32 }> }>
```

- Any broker can answer; it reads brokers and partition leaders from etcd.
- `leader` is a broker `id`, `-1` if the partition currently has no leader.
- Clients bootstrap from any broker, then connect to each leader; they refresh metadata
  on error 3 or 6.
- *Alt:* clients read etcd themselves: one API fewer, but every client (CLI, chat,
  gateway) needs etcd access and must know the key layout.

## 8. ListOffsets (api_key 2)

```
request:  topic:string  partition:i32  time:i64      -1 = latest, -2 = earliest
response: error:i16  offset:i64
```

- latest = `high_watermark`; earliest = first offset still on disk after retention.
- Other `time` values are not supported in v0 (would need a time index) -> error -1.
- `error` is included so the broker can answer 3 or 6.
- *Alt:* fold into Fetch (`offset` -1/-2 means latest/earliest): one API fewer, but
  Fetch semantics get muddier.

## 9. Error codes

Same numbers and names as Kafka, so Kafka's docs work as a reference.

| Code | Name | Returned by |
|---|---|---|
| 0 | NONE | all |
| -1 | UNKNOWN | all: unexpected broker error; unsupported ListOffsets `time` |
| 1 | OFFSET_OUT_OF_RANGE | Fetch |
| 2 | CORRUPT_MESSAGE | Produce: CRC mismatch, bad `size` or `magic` |
| 3 | UNKNOWN_TOPIC_OR_PARTITION | Produce, Fetch, ListOffsets |
| 6 | NOT_LEADER_FOR_PARTITION | Produce, Fetch, ListOffsets |
| 10 | MESSAGE_TOO_LARGE | Produce: a message above the broker's max message size |
| 17 | INVALID_TOPIC_EXCEPTION | CreateTopic: bad topic name (section 11) |
| 36 | TOPIC_ALREADY_EXISTS | CreateTopic |
| 37 | INVALID_PARTITIONS | CreateTopic: `partitions` < 1 or > 128 |

- Protocol errors (frame too large, malformed header, unknown `api_key`/`api_version`)
  have no code: the broker closes the connection.
- *Alt:* our own dense numbering 0..n: tidier, but loses the Kafka cross-reference.

## 10. Versioning

- Every API is **v0**. The broker rejects any `(api_key, api_version)` it does not know
  by closing the connection (see open question 8).
- Any change to a request or response layout = new version of that API + a new D#.
  Fixed-layout binary has no field tags, so nothing can be added "compatibly" (DDIA,
  Encoding and Evolution: unlike protobuf/Thrift field tags).
- The message format is versioned separately by `magic`.
- *Alt:* an ApiVersions API (Kafka KIP-35) so clients can negotiate. Useful once a second
  version exists; not needed for v0.

## 11. CreateTopic (api_key 19)

Added for open question 4, following the proposed answer in `etcd-keys.md` §4.

```
request:  topic:string  partitions:i32
response: error:i16
```

- Any broker can answer. It checks the request, places the partitions round-robin over
  the live brokers, and writes them in one etcd transaction that succeeds only if the
  topic does not exist yet (`etcd-keys.md` §4). No controller is needed: if two clients
  create the same topic at once, etcd lets exactly one transaction succeed and the other
  client gets error 36 (DDIA ch. 9: compare-and-set on a linearizable store).
- Checks, in this order, so a bad request never reaches etcd:
  - `topic` empty, longer than 200 characters, `.` or `..`, or with a character
    outside `[A-Za-z0-9._-]` (`etcd-keys.md` §2) -> error 17. Kafka refuses `.` and
    `..` too, and so does `mk-storage`; other names with dots, such as `chat.v2`, are
    fine.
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
  so a client that only needs the topic to exist (e.g. the chat app at startup) treats
  36 as success.
- *Alt:* Kafka's CreateTopics (KIP-4): a `topics` array, each with replication settings,
  and a per-topic `error`. Many topics per round trip, but nested errors; we have no
  replication (P3), and `mk` creates one topic per command.

## 12. Open questions

Answers proposed in the other M0 drafts are noted under each question. None is decided
until the group records it as a D#.

**Depend on other contracts**

1. **Logical vs byte offsets** -> `storage.md`.
   Logical (Kafka >= 0.8): dense sequence numbers, needs an offset -> position index.
   Byte (Kafka paper, 2011): offset = file position, no index, but the `offset` field is
   redundant and offsets are not consecutive. Changes the meaning of `offset`,
   `base_offset`, `high_watermark`, Fetch, ListOffsets and error 1.
   **Proposed answer** (`storage.md` §3): logical offsets, numbered 0, 1, 2, ... per
   partition, as `assign_offsets` already does.
2. **Stored message format = wire format** -> `storage.md`.
   Needed for `sendfile` (section 6). If storage keeps another format, Fetch must
   re-encode and putting `message_set` last no longer buys anything.
   **Proposed answer** (`storage.md` §4): yes. A `.log` file is the produced message sets
   with offsets written in, so any range that starts on a message boundary can be sent
   with `sendfile` unchanged.
3. **Consumers use etcd directly for groups and committed offsets** -> `etcd-keys.md`.
   If yes, this protocol needs no OffsetCommit / JoinGroup APIs (Kafka paper: consumers
   coordinate through ZooKeeper). If no, we add them (modern Kafka group coordinator).
   Cost of "yes": every consumer (stats, archiver, chat, gateway) needs etcd access.
   **Proposed answer** (`etcd-keys.md` §1): yes, for group keys only (members, owners,
   committed offsets). Partition leaders still come from Metadata (section 7), so no
   group APIs are added here.
4. **Topic creation** -> `etcd-keys.md` (and this file if an API is added).
   a) Auto-create on first produce: zero ceremony, but typos create topics and the
   partition count is a broker default. b) CreateTopic API: explicit, broker validates
   and writes etcd; one more API here. c) `mk` writes to etcd directly: no protocol
   change, but `mk` needs etcd access and the key layout.
   **Proposed answer** (`etcd-keys.md` §4): b), a CreateTopic API
   (`topic:string  partitions:i32` -> `error:i16`). Drafted in section 11 with
   `api_key` 19 and Kafka's error codes. `etcd-keys.md` §4 asks for two codes, one of
   them for both a bad name and a bad partition count; Kafka has one for each (17, 37),
   plus 36 for a topic that already exists.

**Raised while drafting**

5. **Head-of-line blocking from the in-order rule (section 3).** A long-poll Fetch holds
   its connection for up to `max_wait_ms`. Proposed: clients open a separate connection
   for long-poll fetches; or switch to out-of-order responses (section 3 alt).
   **Still open.** It now affects the consumer: `etcd-keys.md` §8 sends one long-poll
   Fetch per owned partition, so on one shared connection each fetch waits behind the
   others.
6. **First message bigger than `max_bytes`.** The client gets only a partial message and
   makes no progress. a) Client sees zero whole messages and retries with a larger
   `max_bytes` (old Kafka consumer). b) Broker always returns at least one whole message
   (Kafka KIP-74).
   **Proposed answer** (`storage.md` §7): b). Section 6 notes that a response may then
   exceed `max_bytes`.
7. **Timestamp source.** Producer sets it (CreateTime) or broker overwrites it
   (LogAppendTime). Broker overwrite means recomputing the CRC, since `timestamp` is
   under it.
   **Proposed answer** (`client.md` §9, `storage.md` §4): CreateTime. The producer sets
   `timestamp` and the broker stores it unchanged, so no CRC is recomputed.
8. **Rejecting unknown versions.** Close the connection (proposed) vs an
   UNSUPPORTED_VERSION (Kafka code 35) response, which needs a body shape that every
   API version agrees on.
9. **Metadata for a requested topic that does not exist.** Omit it (shape above) vs a
   per-topic `error:i16` (Kafka).
