# The gateway and moderator image (side project: the chat in a browser). Same
# toolchain and build stage as deploy/Dockerfile; the context is the repo root.
FROM rust:1.96.0-slim-bookworm AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p mk-gateway -p mk-moderator

FROM debian:bookworm-slim
COPY --from=build /src/target/release/mk-gateway /src/target/release/mk-moderator \
    /usr/local/bin/
ENV GATEWAY_BIND=0.0.0.0:8080
EXPOSE 8080
CMD ["mk-gateway"]
