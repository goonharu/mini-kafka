# One image for the whole cluster: the broker (`mk-broker`), the CLI (`mk`),
# the stats app (`mk-stats`) and the chat app (`mk-chat`).
# Build context is the repo root (see compose.yaml); Dockerfile.dockerignore
# keeps target/ and .git out of it.

# Same toolchain as rust-toolchain.toml, so rustup downloads nothing extra.
FROM rust:1.96.0-slim-bookworm AS build
# etcd-client generates its gRPC code with protoc at build time. Debian's
# protobuf-compiler lacks google/protobuf/*.proto; libprotobuf-dev has them.
RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p mk-broker -p mk -p mk-stats -p mk-chat-tui

FROM debian:bookworm-slim
COPY --from=build /src/target/release/mk-broker /src/target/release/mk \
    /src/target/release/mk-stats /src/target/release/mk-chat /usr/local/bin/
# The broker keeps broker.id and its partition logs here (MK_DATA_DIR).
RUN mkdir -p /data
ENV MK_DATA_DIR=/data
EXPOSE 9092
CMD ["mk-broker"]
