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
| 3. Producer, Chat & Deploy | Arthur Pasomthong | Aung Htin Kyaw | `crates/protocol`, `crates/client` (producer module), `crates/cli`, `apps/chat-tui`, `apps/gateway`, `web/`, `deploy/` |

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

## Architecture

_D1, D2, ... are added during M0 (contracts)._
