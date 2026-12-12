# Setting up cloudbuild

`cloudbuild` offloads Cargo, Bun, Vite, and generic workspace builds to your own servers (Mac Studio, Linux, Windows) or to Cloudflare Containers over WebSocket + JSON-RPC 2.0.

## 1. Install the CLI

```sh
cargo install cloudbuild --locked
```

This installs two executables in `~/.cargo/bin`:
- `cloudbuild`: server, host manager, generic `exec`, and multi-tool shim manager.
- `cargo-cloud`: Cargo subcommand (`cargo cloud build`, `cargo cloud test`, `cargo cloud check`).

## 2. Choose a build host

### Option A: Self-hosted (Mac Studio, Linux, Windows)

```sh
TOKEN=$(openssl rand -hex 32)
cloudbuild serve --listen 0.0.0.0:7420 --token "$TOKEN"
```

Add `--docker rust:slim-bookworm` to isolate builds in Docker instead of running natively.

### Option B: Cloudflare Containers (`workers/cloudbuild-worker`)

```sh
cd workers/cloudbuild-worker
bun install
# Configure a custom domain + Cloudflare Access in wrangler.local.jsonc (keep workers_dev: false)
wrangler deploy --config wrangler.local.jsonc
```

## 3. Connect your machine

```sh
cloudbuild host add my-host https://build.example.com --token "$TOKEN" --default
cloudbuild ping
```

For Cloudflare Access–protected workers, also pass `--cf-access-id` and `--cf-access-secret`.

## 4. Enable transparent shims (optional)

```sh
cloudbuild shim install
export PATH="$HOME/.cloudbuild/shims:$PATH"
```

This installs `~/.cloudbuild/shims/{cargo,bun,vite}`:
- **Offloaded remotely:** `cargo build/check/clippy/test/bench/doc/nextest`, `bun build/test`, `bun run build/typecheck/test/lint`, `vite build`.
- **Kept local:** `cargo metadata/fmt/add/update`, `bun install/add/dev`, `vite dev`.
- **Escape hatch:** prefix any command with `CLOUDBUILD=local`.
