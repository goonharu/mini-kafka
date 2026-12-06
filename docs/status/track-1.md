# Track 1: Broker & Storage
Owner: Aung Htin Kyaw · Reviewer: Hardik Vijay · Updated: 2026-12-07

Paths: `crates/storage`, `crates/broker`

Only this track's owner (or their agent) edits this file. Update it in the same PR
as the code it describes. Format: docs/AGENTS.md, section 8.

## Stage
M0 (contracts, together): decided and merged (#13, D1-D14)
M1 (storage): in review (#8 → #9 → #10/#11)
M2 (broker): started on branch `feat/broker-server`

## Done on main
- nothing yet (scaffold only)

## In progress
- Storage M1 in review: #8 (contract draft), #9 (segments), #10 (LogManager, D9 topic
  names), #11 (notifier). See those branches' status file for details.
- Broker on `feat/broker-server` (from `main`):
  - [x] settings (flags with env fallbacks) and `data_dir/broker.id` check
  - [x] etcd registration (D12): `/mk/brokers/<id>` on a 10 s lease, create-only, keep-alive
    every TTL/3, keeps serving and recovers in the background, lease revoked on
    SIGTERM/Ctrl-C. etcd tests are `#[ignore]` (need `ETCD_ENDPOINTS`).
  - [x] TCP accept loop with D1 framing (u32 BE length, 16 MiB max), one task per
    connection, answers in request order; dispatch is a stub that closes the connection
    until #4 merges. Draft PR #14.
  - [x] etcd side of Metadata and CreateTopic (D11): live brokers and placements read at
    one revision (leader = placed broker if alive, else -1; missing topics left out);
    CreateTopic checks D9 name (17) and 1-128 partitions (37) before etcd, places
    round-robin over live brokers from a random start, one create-only transaction (36
    if the topic exists). Not wired to the wire protocol until #4 merges.

## Ready for other tracks to use
- **Broker settings** (on `feat/broker-server`, not merged yet; names are final). Each
  flag has an env var; a flag wins over its env var.

  | Env var | Flag | Default | Notes |
  |---|---|---|---|
  | `MK_BROKER_ID` | `--broker-id` | required | `i32`, 0 or more, unique per cluster |
  | `MK_BIND_ADDR` | `--bind-addr` | `127.0.0.1:9092` | `ip:port` to listen on; Compose: `0.0.0.0:9092` |
  | `MK_ADVERTISED_ADDR` | `--advertised-addr` | the bind address | `host:port` registered in etcd (D12); required with a `0.0.0.0` bind; never `0.0.0.0` |
  | `MK_ETCD_ENDPOINTS` | `--etcd-endpoints` | `127.0.0.1:2379` | comma-separated, e.g. `etcd:2379` |
  | `MK_DATA_DIR` | `--data-dir` | required | holds `broker.id` and partition logs; one per broker |
  | `RUST_LOG` | - | `info` | log level |

  A data dir remembers its broker id in `broker.id`; starting another id on it fails.
  Until log reopen (PLAN §5 stretch 2), a restarted broker needs a fresh data dir.
- **Build note:** `etcd-client` needs `protoc` at build time. macOS: `brew install
  protobuf`; Docker build stage (Debian): `apt-get install -y protobuf-compiler`.
- **Shutdown:** the broker revokes its lease on SIGTERM (`docker stop`) or Ctrl-C, so its
  key goes at once; a killed broker's key goes within 10 s.

## Blocked on / needs from others
- `mk-protocol` codec (#4, Track 3) for broker dispatch; stubbed until it merges.
- `mk-storage` (#9/#10/#11) for Produce/Fetch; the broker has its own copy of the D9
  name check until #10 merges.

## Contract change requests
- none on this branch (storage.md requests are on #10)
