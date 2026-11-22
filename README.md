# Mini Kafka

A distributed, partitioned, pull-based log inspired by
*Kafka: a Distributed Messaging System for Log Processing* (Kreps, Narkhede, Rao, 2011),
with a group chat app on top for demonstration. Coordination uses etcd instead of ZooKeeper.

**Team:** Aung Htin Kyaw · Arthur Pasomthong · Hardik Vijay

## Docs

- [Design decisions](docs/DECISIONS.md)
- [Contributing: ownership, git workflow, checks](docs/CONTRIBUTING.md)

## Layout

| Path | Package | What it is |
|---|---|---|
| `crates/protocol` | `mk-protocol` | Wire format shared by clients and brokers (encode/decode, CRC32) |
| `crates/storage`  | `mk-storage`  | Segment files, offset index, retention, crash recovery |
| `crates/broker`   | `mk-broker`   | Broker server (fetch path, sendfile, long-polling) |
| `crates/client`   | `mk-client`   | Producer + consumer, etcd consumer groups and rebalancing |
| `crates/cli`      | `mk`          | Command-line tool |
| `apps/chat-tui`   | `mk-chat-tui` | Terminal chat client |
| `apps/gateway`    | `mk-gateway`  | WebSocket gateway for the web chat page |
| `apps/stats`      | `mk-stats`    | Statistics consumer group |
| `apps/archiver`   | `mk-archiver` | Archiver consumer group |
| `web/`            | -             | Web chat page (Phase 2) |
| `deploy/`         | -             | Dockerfile and docker-compose (Phase 1) |
| `docs/`           | -             | Decisions, contributing guide, proposal |

## Build

    cargo build
    cargo test
