# Track 3: Producer, Chat & Deploy
Owner: Arthur Pasomthong · Reviewer: Aung Htin Kyaw · Updated: 2026-12-05

Paths: `crates/protocol`, `crates/client` (producer module), `crates/cli`, `apps/chat-tui`, `apps/gateway`, `web/`, `deploy/`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M0 (contracts, together): in progress

## Done on main
- nothing yet (scaffold only)

## In progress
- protocol contract draft (`docs/contracts/protocol.md`, branch `docs/protocol`)
- `mk-protocol` codec, built against the draft before any D# (branch `feat/protocol-codec`):
  primitive types (§2), framing (§1), request/response headers (§3) and
  message format + CRC32 + message sets (§4) and broker-side `assign_offsets` done;
  API bodies (§5–8) next

## Ready for other tracks to use
- nothing yet

## Blocked on / needs from others
- M0 contracts (wire messages, storage API, client API, etcd keys)

## Contract change requests
- none
