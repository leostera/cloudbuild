# cloudbuild

`cloudbuild` turns the computers you already own — a Mac Studio under your desk, a Linux box with a GPU, a Windows workstation — into a single remote build cluster, backed by *Cloudflare Containers* when your own machines are busy or away.

Instead of burning your laptop's battery compiling Rust, running Bazel, or building Docker images, `cloudbuild` syncs only what changed, picks the best machine with room to spare, streams the output back to your terminal, and caches build artifacts across your network and Cloudflare R2.

## How it works

<p align="center">
  <img src="docs/architecture.svg" alt="cloudbuild architecture: laptop routing across LAN peers and elastic Cloudflare Containers with a 3-tier cache waterfall" width="100%" />
</p>

When you run a build, the local daemon checks which machines are reachable directly over your LAN. If a matching machine is free, it connects straight there and skips the cloud hop altogether. Over the internet, it routes through your Cloudflare Worker and moves bulk files through presigned R2 URLs.

Scheduling looks at real CPU load first. It avoids sending work back to the laptop you're typing on, spreads parallel bursts across idle peers, and skips overloaded machines whenever a healthy one is available. Once aggregate load across your cluster crosses *85%*, anything that can run in a Linux container automatically spills over to Cloudflare Containers — keeping your own hardware responsive for macOS, Windows, and GPU work.

## Getting started

### 1. Deploy your hub

The control plane runs on Cloudflare Workers, Durable Objects, R2, and Containers:

```sh
cd workers/cloudbuild-worker
bun install
cf deploy
```

If you're deploying from macOS without Docker Desktop, point `DOCKER_HOST` at `cloudbuild`'s Mesh Docker Proxy so a Linux peer builds and pushes the container images for you:

```sh
DOCKER_HOST="unix://$HOME/.cloudbuild/docker.sock" cf deploy
```

### 2. Join your machines

On each machine you want in your mesh, register your hub and install the background daemon (`launchd` on macOS, `systemd` on Linux, Scheduled Task on Windows):

```sh
cloudbuild host add mesh https://cloudbuild.example.com --token "$TOKEN" --default
cloudbuild daemon install
cloudbuild status
```

Once your machines are online, check the fleet or open the live dashboard:

```sh
cloudbuild nodes
cloudbuild dash
```

## Everyday workflows

### Run any command remotely

`cloudbuild exec` scans your workspace with `.gitignore` awareness, sends only missing files, runs your command on the best matching host, and optionally pulls artifacts back:

```sh
cloudbuild exec -- cargo test
cloudbuild exec --os linux --gpu -- ./train.sh
cloudbuild exec --os macos --artifact-dir .dist -- cargo build --release
cloudbuild exec --cloud -- bun run build
```

You can also ask for tools *without* pre-tagging every machine. With `--probe`, the hub lazily checks peers on demand and caches the result:

```sh
cloudbuild exec --probe "spock>=0.17.0" -- spock check spec/
cloudbuild exec --probe "cuda=sh:command -v nvidia-smi" -- nvidia-smi
```

If you always want a certain folder to run in the cloud or on a specific box, bind that directory prefix once:

```sh
cloudbuild bind --cloud ~/Developer/untrusted-repo
cloudbuild bind --node mac-01 ~/Developer/ios-app
```

### Rust, Bazel, Vite, and Docker

- **Cargo & `rustc`:** Run `cargo cloud test` directly, enable the global `rustc-wrapper` for shared compilation caching across your fleet, or install optional shims with `cloudbuild shim install`.
- **Bazel RBE:** The local daemon exposes a REAPI v2.2 gRPC gateway (`127.0.0.1:9092`), so `bazel test --config=cloud //...` runs remotely across your mesh backed by a 3-tier cache (local disk → LAN peers → R2).
- **Lazy dependency mounts:** Push `node_modules` or `.venv` once with `cloudbuild cache push node_modules`, then mount it lazily via NFSv3/FUSE with `cloudbuild mount node_modules` — or let `vp-cloudbuild` auto-mount it for Vite / Vite+ projects.
- **Remote Docker from macOS:** Point `DOCKER_HOST="unix://$HOME/.cloudbuild/docker.sock"` at the local daemon and run normal `docker` commands against a Linux peer on your LAN.
- **AI agents & remote jobs:** The hub exposes `/mcp` (supporting MCP file uploads and async tasks) and `/jobs` so coding agents can kick off builds, stream logs, and fetch artifacts cleanly.

## Commands at a glance

Every subcommand supports `--json` for scripting and `--fresh` to bypass the daemon's hot cache.

| Command | What it does |
| --- | --- |
| `cloudbuild dash` | Live terminal dashboard (fleet, LAN latency, cache waterfall, job stream) |
| `cloudbuild nodes` | Show online/offline peers, latency, load, RAM, and tags |
| `cloudbuild status` | Local daemon health, RBE gateway, cache usage, and node info |
| `cloudbuild exec` | Run a command on the mesh with capability routing and artifact sync |
| `cloudbuild bind` | Pin a local directory prefix to a host, node, or `--cloud` |
| `cloudbuild cache` | Inspect, prune, or push tiered cache trees |
| `cloudbuild mount` | Lazily mount cached dependency trees via NFSv3/FUSE |
| `cloudbuild daemon` | Install, run, or inspect the background service |
| `cloudbuild host` | Add, remove, or switch build hubs |
| `cloudbuild config` | View or edit `~/.cloudbuild/config.toml` |
| `cloudbuild shim` | Install or remove optional PATH shims |

## Built for reliability

The load balancer, cloud overflow, tiered cache, relay loop prevention, and capability probe logic are formally checked with Spock models, chaos-tested against the real code under partitions and bit-rot, and backed by machine-checked Lean 4 proofs. See [CONTRIBUTING.md](CONTRIBUTING.md) for the repo layout and how to run the verification suite.

## License

MIT
