# Plan to the 2026-12-09 deadline: Mini Kafka

Updated: 2026-12-06 · Agreed by: Aung Htin Kyaw, Arthur Pasomthong, Hardik Vijay

The whole project is due **Wednesday 2026-12-09**. This is the 3-day plan every member
and every agent follows. Decisions live in `docs/DECISIONS.md` (D1–D14); the scope cut
is **W6** and the review/sync rules are **W5**. This file only schedules them and
changes only by group agreement, through a docs PR.

**For agents:** read this file and the three status files before every step.
- Build only what is on the **must** list (W6) unless your member says the must list is
  done. Never start a **cut** item.
- Do not start work whose "Needs" is not merged on `main` yet; code against a stub and say
  so in your status file.
- If this plan and the code or a contract disagree, DECISIONS.md wins; if still unclear,
  stop and ask your member.

---

## 1. The goal: one working path

The demo the must list adds up to, in Docker Compose (3 brokers + etcd):

1. `mk create chat --partitions 6` → partitions placed over the 3 brokers (D11).
2. `mk produce chat --key-separator :` with lines like `room1:hello` → each room's
   messages stored on its partition's broker (D4).
3. Two or three `apps/stats` instances in one group split the partitions (Algorithm 1, D13)
   and print per-room counts and lag (D3).
4. Kill one stats instance → the others rebalance and carry on from the committed offsets.
5. `mk consume chat` (assign mode, D14) shows every message as it arrives (long-poll).

## 2. Day by day

| Day | Track 1: Goon (broker and storage) | Track 2: Hardik (groups and consumer) | Track 3: Arthur (protocol, producer, deploy) |
|---|---|---|---|
| **Sun 6 (tonight)** | Get this PR approved (Arthur or Hardik merges it) · `validate_topic_name` → lowercase (D9) · review #3, #4 | Approve this PR · start group membership on leases and the one-revision watch (D13), against a local etcd, no broker needed | Approve this PR · apply the M0 code changes to #4: `MAGIC = 1` and the lowercase topic check (D9); the byte ranges and the CreateTopic codec are already on #4 |
| **Mon 7** | As reviewer, merge Arthur's #3 → #4, then #5 → #6 → #7 · once Hardik merges #8 → #9 → #10/#11: swap the test stamper for `assign_offsets` (use its byte ranges, drop `message_bounds`; storage's test messages move to `MAGIC = 1` in the same step) · **storage:** fsync before publish in `append`, directory fsync after new files (D8) · **broker:** TCP server, Produce, Fetch, ListOffsets on storage · etcd registration (D12) · Metadata from etcd · CreateTopic (D11) · placement checks (errors 3, 6) · reject negative Fetch `max_bytes` · write a `broker.id` file in `data_dir` and refuse to start on a mismatch · create a partition's log lazily (`get_or_create`) after the placement check says it is ours | As reviewer, merge Goon's #8 → #9 → #10/#11 · **Algorithm 1** and ownership transactions (D13) · consumer fetch loop and assign mode (D14), coded against the shared `conn.rs` / `metadata.rs` / `error.rs` API (client.md §2–4) until #6 lands them at noon; tested against **Hardik's own** small fake broker in `crates/client/tests` | As reviewer, merge Hardik's #12 · **by noon:** move the producer's private connection, metadata and error code into the shared `crates/client` files `conn.rs`, `metadata.rs`, `error.rs` on #6 (Hardik's fetch loop uses them) · (`mk create` on CreateTopic is already on #7) · **Docker Compose:** 3 brokers + etcd, `advertised_addr`, a `chat` topic |
| **Tue 8** | **Integration by midday** (section 3) · long-poll Fetch on the notifier · fix what integration finds | Guarded commits (D13) · **`apps/stats`:** per-room counts and lag, run as a group | `mk consume` (assign mode) once the consumer lands · help integration · stretch: chat TUI |
| **Wed 9** | **Feature freeze at noon** · demo rehearsal · README run instructions · contract docs → decided | Same | Same |

**Evening syncs (W5):** each day ~15 min, everyone reads out their status file and says
what blocks them.

## 3. Integration checkpoint: Tuesday midday

The section 1 path works end to end in Docker Compose. If it does not by Tuesday evening,
everyone stops their own track and works on whatever blocks it. No stretch item starts
before this passes.

## 4. Merge order

No force-pushes (AGENTS.md §6). After a PR merges, the next PR's base is retargeted to
`main` (GitHub does this by itself when the merged base branch is deleted) and `main` is
**merged** into it, not rebased. The track's reviewer approves and merges within 4 hours
(W5); nobody merges their own PR.

| Step | PR | What | Reviewer |
|---|---|---|---|
| 1 | this PR | D1–D14, W5, W6, this plan | Arthur + Hardik |
| 2 | #3 | protocol contract (still draft is fine; DECISIONS.md wins) | Goon |
| 3 | #4 | protocol codec with the M0 changes | Goon |
| 4 | #8 | storage contract (draft) | Hardik |
| 5 | #9, then #10 and #11 | storage M1, LogManager, notifier | Hardik |
| 6 | #12 | etcd contract (draft) | Arthur |
| 7 | #5 | client contract (draft) | Goon + Hardik |
| 8 | #6 | producer | Goon |
| 9 | #7 | `mk` CLI | Goon |

## 5. Stretch, in order (only after section 3 passes)

1. Chat TUI on assign mode (Arthur)
2. Minimal log reopen, so a broker can restart with its data (Goon). Until then a broker
   restart needs a fresh data directory and a fresh etcd; the demo kills a **consumer**,
   not a broker.
3. sendfile on Linux (Goon). Brokers run in Docker, so Linux only; native dev runs keep
   the `pread` copy path.
4. Phase 2 on laptops, brokers in Docker, using `advertised_addr` (Arthur)

Cut for this deadline (W6): gateway and web page, archiver, retention, full crash
recovery, benchmarks.

## 6. Last thing on Wednesday

Each owner updates their contract in `docs/contracts/` from draft to decided, to match
DECISIONS.md: Arthur `protocol.md` and `client.md` (with Hardik's consumer API moved in
from `etcd-keys.md` §8), Goon `storage.md`, Hardik `etcd-keys.md`.
