# Track 3: Producer, Chat & Deploy
Owner: Arthur Pasomthong · Reviewer: Aung Htin Kyaw · Updated: 2026-12-04

Paths: `crates/protocol`, `crates/client` (producer module), `crates/cli`, `apps/chat-tui`, `apps/gateway`, `web/`, `deploy/`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M0 (contracts, together): not started

## Done on main
- nothing yet (scaffold only)

## In progress
- Docker Compose (branch `feat/deploy-compose`, from main; P5 Phase 1, W6): `deploy/compose.yaml`
  with etcd + `broker-1..3` (advertise `broker-N:9092`, D12), a `create-topics` job that
  waits for all 3 brokers then makes `chat` with 6 partitions (D11), and `mk` for
  `docker compose run`. One image (`deploy/Dockerfile`, Rust 1.96.0 + protoc) with
  `mk-broker` and `mk`. Runs fully once the broker (#14) and `mk` (#7) are on main.
  See `deploy/README.md`.

## Ready for other tracks to use
- nothing on main yet. For apps in Compose (e.g. `apps/stats`): join the default network
  and bootstrap from `broker-1:9092,broker-2:9092,broker-3:9092`, etcd at `etcd:2379`.

## Blocked on / needs from others
- M0 contracts (wire messages, storage API, client API, etcd keys)

## Contract change requests
- none
