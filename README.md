# cargo-cloud

Run Cargo builds, checks, clippy, and tests remotely on your own machines (Mac Studio, Linux, Windows) or on **Cloudflare Containers**, over one streaming **WebSocket + JSON-RPC 2.0** protocol.

Install the optional `cargo` PATH shim and plain `cargo build`, `cargo check`, `cargo clippy`, and `cargo test` offload automatically while `cargo metadata`, `cargo fmt`, and `rust-analyzer` stay local.

## Quick start

### 1. Run a build host

On your Mac Studio, Linux box, or Windows workstation:

```sh
TOKEN=$(openssl rand -hex 32)
cargo cloud serve --listen 0.0.0.0:7420 --token "$TOKEN"
```

To execute builds inside a Docker image on a self-hosted machine:

```sh
cargo cloud serve --listen 0.0.0.0:7420 --token "$TOKEN" --docker rust:1.89
```

Or deploy the Cloudflare Worker + Containers backend in [`workers/cargo-cloud-worker`](workers/cargo-cloud-worker/):

```sh
cd workers/cargo-cloud-worker
bun install
# Configure your custom domain + Cloudflare Access in wrangler.jsonc (workers_dev stays false)
bun run deploy
```

### 2. Connect your laptop

```sh
cargo cloud host add mac-01 ws://mac-01.local:7420 --token "$TOKEN" --default
cargo cloud ping

# Explicit usage:
cargo cloud check
cargo cloud test
cargo cloud build --release
```

### 3. Optional transparent `cargo` shim

```sh
cargo cloud shim install
export PATH="$HOME/.cargo-cloud/shims:$PATH"

# Now plain `cargo` offloads build/check/clippy/test/bench/doc/nextest:
cargo test

# Bypass for a single command:
CARGO_CLOUD=local cargo test
```

## Architecture

- [`crates/cargo-cloud-protocol`](crates/cargo-cloud-protocol/): Pure typed WebSocket JSON-RPC 2.0 + binary chunk framing (`[version][kind][stream_id][payload]`).
- [`crates/cargo-cloud-sync`](crates/cargo-cloud-sync/): `.gitignore`-aware BLAKE3 workspace scanner, content-addressed blob store, and safe delta materializer.
- [`crates/cargo-cloud`](crates/cargo-cloud/): Unified CLI, PATH shim, WebSocket client, and `serve` daemon (native + Docker).
- [`workers/cargo-cloud-worker`](workers/cargo-cloud-worker/): Thin Cloudflare Worker + `BuildBox` Durable Object + Container snapshot router running the same `cargo-cloud serve` binary.
- [`docs/rfds/RFD0001-cargo-cloud.md`](docs/rfds/RFD0001-cargo-cloud.md): Protocol, invariants, and design tradeoffs.

## Develop

```sh
cargo fmt --all --check
cargo gc clippy --workspace --all-targets -- -D warnings
cargo gc test --workspace
bun install
bun run typecheck
bun run test:workers
```

## License

MIT
