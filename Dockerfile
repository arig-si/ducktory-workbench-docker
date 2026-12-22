# syntax=docker/dockerfile:1
FROM rust:1.100.0-slim-trixie AS build
ARG TARGETARCH
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
COPY crates crates
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=ducktory-workbench-docker-target-${TARGETARCH},target=/src/target,sharing=locked \
    cargo build --locked --release --workspace \
 && install -D -t /out target/release/ducktory-workbench-docker target/release/ducktory-agent

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY LICENSE NOTICE /usr/share/doc/ducktory-workbench-docker/
WORKDIR /var/lib/ducktory
ENTRYPOINT ["/usr/local/bin/ducktory-workbench-docker"]
