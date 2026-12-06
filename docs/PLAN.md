# Plan after M0: Mini Kafka

Updated: 2026-12-06 · Agreed by: Aung Htin Kyaw, Arthur Pasomthong, Hardik Vijay

This is the shared plan every member and every agent follows after M0. It says what
happens next, in which order, and who does it. Decisions themselves live in
`docs/DECISIONS.md` (D1–D14, W5); this file only schedules them. It changes only by
group agreement, through a docs PR.

**For agents:** read this file and the three status files before every step. Do not start
work whose "Needs" column is not merged on `main` yet. If this plan and the code or a
contract disagree, stop and ask your member.

---

## 1. Contract updates: draft → decided

Each owner updates their contract to match the decisions, sets its status line to
**decided (M0, 2026-12-06)**, and removes the open questions the decisions answered.

| Owner | Contract (PR) | Changes |
|---|---|---|
| Arthur | `protocol.md` (#3) | magic = 1 (D2); §6: a response may exceed `max_bytes` because at least one whole message is returned (D5); topic names lowercase (D9); `assign_offsets` returns start positions (D4); CreateTopic as in D11 |
| Arthur + Hardik | `client.md` (#5) | Apply D7; move the consumer API from `etcd-keys.md` §8 into `client.md` (D14) |
| Goon | `storage.md` (#8) | §11: `data_dir` is an argument to `LogManager::open`; resolve §13 with D4, D5, D6, D8, D9 (lowercase), D12 (pinned) |
| Hardik | `etcd-keys.md` (#12) | §3: keep serving on lease loss (D12); topic names lowercase (D9); §8 moves to `client.md` |

## 2. Code changes from M0

| Owner | Where | Change | Needs |
|---|---|---|---|
| Arthur | `mk-protocol` (#4) | `MAGIC = 1`; `assign_offsets` returns start positions; CreateTopic request/response and errors 17, 36, 37; lowercase topic-name check | #3 updated |
| Goon | `mk-storage` (#9–#11) | `validate_topic_name` → lowercase (D9) | — |
| Goon | `mk-storage` | Replace the test offset stamper with `mk_protocol::assign_offsets`, using its start positions; drop `message_bounds` | #4 merged |

## 3. Merge order

Each PR is rebased on `main` after the one before it merges. The track's reviewer
approves and merges; nobody merges their own PR.

| Step | PR | What | Reviewer |
|---|---|---|---|
| 1 | this PR | D1–D14, W5, this plan | Arthur + Hardik |
| 2 | #3 | protocol contract (decided) | Goon |
| 3 | #4 | protocol codec | Goon |
| 4 | #8 | storage contract (decided) | Hardik |
| 5 | #9, then #10 and #11 | storage M1, LogManager, notifier | Hardik |
| 6 | #12 | etcd contract (decided) | Arthur |
| 7 | #5 | client contract (decided, with consumer API) | Goon + Hardik |
| 8 | #6 | producer | Goon |
| 9 | #7 | `mk` CLI | Goon |

## 4. Next milestones per track

| Track | Next | Needs | Then |
|---|---|---|---|
| 1. Broker & Storage (Goon) | **M2 broker:** TCP server and framing; Produce, Fetch, ListOffsets on storage; Metadata from etcd; CreateTopic (D11); etcd registration with lease and `advertised_addr` (D12); placement checks returning errors 3 and 6 | #4, #9 merged | **M3:** sendfile (Linux and macOS), long-poll on the notifier, retention, crash recovery, fsync timer (D8) |
| 2. Coordination & Groups (Hardik) | **M1:** group membership on leases, watches from one revision (D13) | #12 merged | **M2:** Algorithm 1 and ownership transactions · **M3:** consumer client, guarded commits, assign mode (D14) · **M4:** stats, archiver |
| 3. Producer, Chat & Deploy (Arthur) | M1/M2 are built (#4, #6, #7). Apply the M0 code changes, then **M3:** Docker Compose with 3 brokers + etcd and `advertised_addr` | #4 merged | **M4:** chat TUI and gateway on assign mode, web page; `mk consume` once the consumer lands |

**Integration checkpoint (Phase 1):** in Docker Compose, `mk produce` → broker → stored
→ read back by a consumer group (archiver or stats), with a rebalance shown by killing one
consumer.

**Fallback if Track 3 falls behind:** the gateway and web page move to whoever is free
first (Track 1 has no M4).

## 5. Dates

| Item | Target |
|---|---|
| Final deadline | TBD |
| All M0 PRs merged (section 3) | TBD |
| Track 1 M2 · Track 2 M1 · Track 3 M3 | TBD |
| Integration checkpoint (Phase 1) | TBD |
| Phase 2 (laptops on LAN) | TBD |

## 6. Working agreements

- Reviews within 24 hours; a short sync twice a week (W5).
- Every agent follows `docs/AGENTS.md`; every PR updates its track's status file.
- New design questions go to the owner (inside a track) or the group (contracts), and
  end up as a new D# in `docs/DECISIONS.md`.
