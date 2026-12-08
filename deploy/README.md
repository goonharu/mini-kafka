# Deploy: Phase 1, Docker Compose

3 brokers + etcd on one machine (P5, W6). Run every command from the repo root.

```sh
docker compose -f deploy/compose.yaml up -d --build    # etcd, broker-1..3, then the chat topic
docker compose -f deploy/compose.yaml logs -f create-topics
docker compose -f deploy/compose.yaml run --rm mk topics
```

## The demo (PLAN §1)

```sh
# Produce: lines like `room1:hello`, key before the ':' (one room = one partition).
docker compose -f deploy/compose.yaml run --rm -i mk produce chat --key-separator :
# Offsets per partition.
docker compose -f deploy/compose.yaml run --rm mk offsets chat
```

`mk consume chat` comes with #20; the stats app joins once Track 2's consumer lands.

## How it fits together

| Service | What | Settings |
|---|---|---|
| `etcd` | coordination (D10, D12) | no host port (no password); use `exec etcd etcdctl` |
| `broker-1..3` | `mk-broker`, ids 1–3 | bind `0.0.0.0:9092`, advertise `broker-N:9092` (D12); `restart: on-failure:5` |
| `create-topics` | waits for 3 brokers, then `mk create chat --partitions 6 --if-not-exists`, then exits | `TOPIC`, `PARTITIONS`, `BROKERS` |
| `mk` | the CLI, only with `run` (profile `tools`) | `MK_BOOTSTRAP` = the 3 brokers |

- **Clients run inside the Compose network.** Brokers advertise their Compose names, which
  the host cannot resolve, so `mk` runs through `docker compose run` and apps run as
  services. Phase 2 (laptops) advertises each laptop's LAN address instead.
- **`create-topics` waits for all 3 brokers**, because CreateTopic places partitions over
  the brokers live at that moment and never moves them (D11).
- **No volumes.** `docker compose down` then `up` is a fresh cluster. Until log reopen
  (PLAN §5), a broker restart needs a fresh data dir and a fresh etcd anyway, so the demo
  kills a consumer, not a broker.
- **Image:** one `mini-kafka:dev` image with `mk-broker` and `mk`, built with Rust 1.96.0
  and `protoc` (needed by `etcd-client`). Only `broker-1` has `build:`; the other services
  reuse the image by name, so a cold `up --build` builds it once.

## Checks

```sh
docker compose -f deploy/compose.yaml config --quiet         # the file is valid
docker compose -f deploy/compose.yaml exec etcd etcdctl get /mk/brokers --prefix
```

The second line should list 3 brokers with their advertised addresses.
