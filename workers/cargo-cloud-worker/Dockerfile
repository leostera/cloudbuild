# Multi-stage container image for Cloudflare Containers (and optional self-hosted Docker).
# Builds the `cargo-cloud` server binary from the workspace root and runs it on port 8080.

FROM rust:1.89-slim-bookworm AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock* ./
COPY crates ./crates
RUN cargo build --release --bin cargo-cloud

FROM rust:1.89-slim-bookworm AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config libssl-dev ca-certificates git \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/cargo-cloud /usr/local/bin/cargo-cloud

ENV CARGO_HOME=/var/lib/cargo-cloud/cargo-home \
    CARGO_CLOUD_STATE_DIR=/var/lib/cargo-cloud/state \
    CARGO_CLOUD_LISTEN=0.0.0.0:8080 \
    CARGO_CLOUD_CLOUDFLARE=1 \
    CARGO_CLOUD_ALLOW_UNAUTHENTICATED=1

RUN mkdir -p /var/lib/cargo-cloud/cargo-home /var/lib/cargo-cloud/state

EXPOSE 8080
ENTRYPOINT ["cargo-cloud", "serve"]
