# Multi-stage container image for Cloudflare Containers (and optional self-hosted Docker).
# Includes Rust (cargo/rustc), Bun, Node.js, and the `cloudbuild serve` daemon on port 8080.

FROM oven/bun:1-slim AS bun-bin
FROM node:22-bookworm-slim AS node-bin

FROM rust:slim-bookworm AS builder
WORKDIR /build
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock* ./
COPY crates ./crates
RUN --mount=type=bind,source=.,target=/ctx \
    if [ -d /ctx/vendor ]; then \
      mkdir -p .cargo && \
      printf '[source.crates-io]\nreplace-with = "vendored-sources"\n\n[source.vendored-sources]\ndirectory = "/ctx/vendor"\n' > .cargo/config.toml && \
      cargo build --release --offline --bin cloudbuild; \
    else \
      cargo build --release --bin cloudbuild; \
    fi

FROM rust:slim-bookworm AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential pkg-config libssl-dev ca-certificates git \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/cloudbuild /usr/local/bin/cloudbuild
COPY --from=bun-bin /usr/local/bin/bun /usr/local/bin/bun
COPY --from=node-bin /usr/local/bin/node /usr/local/bin/node
RUN ln -sf /usr/local/bin/bun /usr/local/bin/bunx

ENV CARGO_HOME=/var/lib/cloudbuild/cargo-home \
    BUN_INSTALL_CACHE_DIR=/var/lib/cloudbuild/bun-cache \
    CLOUDBUILD_STATE_DIR=/var/lib/cloudbuild/state \
    CLOUDBUILD_LISTEN=0.0.0.0:8080 \
    CLOUDBUILD_CLOUDFLARE=true \
    CLOUDBUILD_ALLOW_UNAUTHENTICATED=true

RUN mkdir -p /var/lib/cloudbuild/cargo-home /var/lib/cloudbuild/bun-cache /var/lib/cloudbuild/state

EXPOSE 8080
ENTRYPOINT ["cloudbuild", "serve"]
