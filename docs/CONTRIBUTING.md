# Contributing to Mini Kafka

## Ownership (DECISIONS.md, T2)

| Track | Owner | Reviewer | Paths |
|---|---|---|---|
| 1. Broker & Storage | Aung Htin Kyaw | Hardik Vijay | `crates/storage`, `crates/broker` |
| 2. Coordination & Groups | Hardik Vijay | Arthur Pasomthong | `crates/client` (consumer + group modules), `apps/stats`, `apps/archiver` |
| 3. Producer, Chat & Deploy | Arthur Pasomthong | Aung Htin Kyaw | `crates/protocol`, `crates/client` (producer module), `crates/cli`, `apps/chat-tui`, `apps/gateway`, `apps/moderator`, `web/`, `deploy/` |

- Work only in your own area.
- **Shared contracts** (`crates/protocol`, the public APIs of `crates/storage` and
  `crates/client`, the etcd key layout) change only after a group decision in DECISIONS.md.
- Need something from another area? Ask its owner instead of editing their files.

## Decisions (DECISIONS.md, T1)
- Area decisions: the area owner decides. Shared contracts: the whole group decides.
- Every decision is added to DECISIONS.md through a pull request.
- Build only what DECISIONS.md specifies. If something isn't decided yet, raise it first.

## Git
- `main` is protected. Branch from an up-to-date `main`:
  `feat/<crate>-<thing>` or `fix/<crate>-<thing>`, e.g. `feat/storage-segments`.
- Small, frequent commits. Conventional Commits with the crate as scope,
  e.g. `feat(storage): add segment index`.
- Open a pull request into `main`; merge after approval from the track's reviewer
  (see Ownership). Never merge your own PR.
- Never force-push to shared branches.

## Before every commit

    cargo fmt --all
    cargo clippy --all-targets -- -D warnings
    cargo test

## Project facts
- Rust 2024 + tokio; etcd via the `etcd-client` crate; custom binary protocol over TCP.
- Guarantees: at-least-once, order within a partition, CRC32 per message. No replication.
