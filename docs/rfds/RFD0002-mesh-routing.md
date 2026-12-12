# RFD 0002: CloudBuild Mesh Hub & Capability-Based Build Routing

- **Status**: Draft → Implementing
- **Authors**: Leandro Ostera, CloudBuild contributors
- **Created**: 2026-12-12
- **Related**: [RFD 0001: CloudBuild](./RFD0001-cloudbuild.md)

## 1. Problem

Single-host remote builds break down as soon as a developer or team owns heterogeneous machines:

- A **Mac Studio** at home has Apple Silicon, Xcode, and iOS/macOS code-signing certificates — it is the *only* machine allowed to sign `.ipa` / `.app` bundles.
- A **Linux workstation** has an NVIDIA GPU (`cuda`, 24 GiB VRAM) for ML/shader/CUDA builds and tests.
- A **Cloudflare Container** pool provides instant elastic Linux CPUs for generic Rust / Bun / Vite builds when no dedicated box is idle or online.

Today, clients must manually pick `--host <name>`, and self-hosted machines behind home/office NAT require VPNs, tunnels, or port-forwarding.

## 2. Goals

1. **Outbound-only Mesh Agents**: Self-hosted macOS, Linux, and Windows machines connect *outbound* over `wss://` to a single cloud **Mesh Hub** (`MeshHub` Durable Object on Cloudflare Workers). No open inbound ports, no static IPs.
2. **Typed Capabilities + Live Telemetry**: Agents auto-detect OS, arch, CPU cores, RAM, GPUs, installed toolchains, and warm workspace directories, combined with explicit capability tags (`--tag ios-signing`, `--tag xcode`, `--tag cuda`).
3. **Constraint-Based Routing with Cache Affinity**: Clients declare requirements (`--require ios-signing`, `--gpu`, `--os linux`, `--min-ram-mb 16384`, `--node mac-01`). The Hub filters eligible online nodes, prefers warm workspaces and free headroom, and bursts to Cloudflare Containers (`BuildBox`) for generic Linux builds when no mesh node matches.
4. **Zero-Translation Session Tunneling**: Chosen agents open an on-demand per-session WebSocket tunnel (`/mesh/session/:id`) wired straight into the existing `cloudbuild serve` RPC handler — full binary streaming, concurrent jobs with zero head-of-line blocking, and zero protocol fork.
5. **Fleet Observability**: `cloudbuild nodes`, `/mcp` (`list_nodes`, `get_node`, `route_preview`), and KeystoneDB persistence give humans and AI agents real-time visibility into the mesh.
6. **Zero-Friction Daemon Install**: `cloudbuild agent install` writes a native `launchd` LaunchAgent (macOS) or `systemd --user` service (Linux) so machines stay registered across reboots.

## 3. Architecture

```text
  macOS Laptop / CI / Agent
      │
      │ wss://<hub>/ws
      │ Headers: X-Cloudbuild-Workspace, X-Cloudbuild-Require,
      │          X-Cloudbuild-Gpu, X-Cloudbuild-Os, X-Cloudbuild-Node, ...
      ▼
┌──────────────────────────────────────────────────────────┐
│  Cloudflare Worker + MeshHub Durable Object ("global")   │
│  ┌─────────────────────┐      ┌────────────────────────┐ │
│  │  Constraint Router  │◄────►│  KeystoneDB ("mesh")   │ │
│  │  • Hard filter      │      │  • Node registry       │ │
│  │  • Affinity + load  │      │  • Build sessions      │ │
│  │  • Container burst  │      └────────────────────────┘ │
│  └──────────┬──────────┘                                 │
│             │                                            │
│   ┌─────────┴──────────────────────────┐                 │
│   │ 1. Control WS (/mesh/agent)        │ Fallback        │
│   │    → accept_session { session_id } │ (plain Linux)   │
│   │ 2. Session WS (/mesh/session/:id)  │                 │
│   │    ↔ piped 1:1 with client WS      │                 │
│   ▼                                    ▼                 │
│  Mesh Agents (outbound wss://)    BuildBox DO Container  │
│  • mac-01 (ios-signing, m2)   • rust-stable          │
│  • linux-gpu-01 (linux, rtx4090)  • bun-vite             │
└──────────────────────────────────────────────────────────┘
```

## 4. Data Model (Parse, Don't Validate)

### 4.1 Identifiers & Capabilities

- **`NodeId`**: `^[a-z0-9][a-z0-9._-]{0,63}$` (e.g. `mac-01`, `linux-01`).
- **`CapabilityTag`**: `^[a-z0-9][a-z0-9._:/-]{0,63}$` (e.g. `ios-signing`, `xcode`, `cuda`, `gpu`, `apple-silicon`).
- **`OsKind`**: `linux | macos | windows`.
- **`ArchKind`**: `x86_64 | aarch64`.
- **`GpuInfo`**: `{ vendor: string, model: string, vram_mb?: u64 }`.
- **`NodeCapabilities`**: static/declared node profile sent on `register`:
  - `node_id`, `hostname`, `os`, `arch`, `cpu_cores`, `total_memory_mb`, `gpus`, `toolchains`, `tags`, `max_concurrency`, `protocol_version`.
- **`NodeTelemetry`**: dynamic load sent on `register` and every `heartbeat` (5s):
  - `load_avg_1m`, `free_memory_mb`, `disk_free_gb`, `active_jobs`, `warm_workspaces`, `uptime_secs`.

### 4.2 Routing Constraints

Passed via HTTP headers on `/ws` (or JSON body on `POST /mesh/route-preview`):

| Header | CLI Flag | Meaning |
| --- | --- | --- |
| `X-Cloudbuild-Node` | `--node <id>` | Pin to a specific registered node |
| `X-Cloudbuild-Require` | `--require <tag>` (repeatable) | Comma-separated tags/toolchains all required |
| `X-Cloudbuild-Os` | `--os <linux\|macos\|windows>` | Required operating system |
| `X-Cloudbuild-Arch` | `--arch <x86_64\|aarch64>` | Required CPU architecture |
| `X-Cloudbuild-Gpu` | `--gpu` | Require at least one detected GPU (or `gpu` tag) |
| `X-Cloudbuild-Min-Ram-Mb` | `--min-ram-mb <mb>` | Minimum free (or total if idle) RAM in MiB |
| `X-Cloudbuild-Fallback` | `--no-container` (`none`) | `container` (default) or `none` |

### 4.3 Routing Algorithm

1. **Staleness filter**: ignore agents whose last heartbeat is older than `45s` or whose control socket is closed.
2. **Hard constraints**:
   - If `node` is pinned: must equal `capabilities.node_id`.
   - If `os` / `arch` specified: exact match.
   - If `gpu == true`: `capabilities.gpus.length > 0 || capabilities.tags.includes("gpu")`.
   - If `min_memory_mb` specified: `capabilities.total_memory_mb >= min_memory_mb` and `telemetry.free_memory_mb >= min_memory_mb * 0.5`.
   - For every tag in `require_tags`: must appear in `capabilities.tags` OR `capabilities.toolchains` (or match `os`/`arch`).
   - Capacity: `telemetry.active_jobs < capabilities.max_concurrency`.
3. **Scoring** (higher wins):
   - **Workspace locality**: `+50.0` if `workspace_id` is in `telemetry.warm_workspaces`.
   - **Slot headroom**: `+25.0 * ((max_concurrency - active_jobs) / max_concurrency)`.
   - **Memory headroom**: `+15.0 * clamp(free_memory_mb / max(total_memory_mb, 1), 0, 1)`.
   - **CPU headroom**: `+10.0 * clamp(1 - load_avg_1m / max(cpu_cores, 1), 0, 1)`.
   - Tie-breaker: lexicographic `node_id` for determinism.
4. **Container burst fallback**:
   - Triggered only when **zero** mesh agents match AND `fallback != "none"` AND constraints are compatible with Cloudflare Linux Containers (`!node`, `!gpu`, `!os || os === "linux"`, `!arch || arch === "x86_64"`, every required tag in `CONTAINER_BUILTINS = { "linux", "x86_64", "cargo", "rustc", "bun", "node", "vite", "container" }`).
   - Otherwise fail fast with HTTP `503` naming the unmet constraints and listing currently online nodes so the caller knows immediately why no host was picked.

## 5. Control & Session Tunnel Protocol

1. **Control WS (`GET /mesh/agent`)**:
   - Authenticated with the exact same `authorizeRequest` (Bearer token and/or Cloudflare Access JWT).
   - Agent → Hub: `{ "type": "register", "capabilities": ..., "telemetry": ... }`
   - Hub → Agent: `{ "type": "registered", "node_id": "...", "heartbeat_interval_ms": 5000 }`
   - Agent → Hub (every 5s & on job count change): `{ "type": "heartbeat", "telemetry": ... }`
   - Hub → Agent (on incoming build): `{ "type": "accept_session", "session_id": "<uuid>", "workspace_id": "..." }`
2. **Session Tunnel WS (`GET /mesh/session/<session_id>`)**:
   - One-time unguessable UUID valid for 15 seconds.
   - Hub binds `clientWs` ↔ `agentSessionWs` inside `MeshHub`:
     - Any client frames sent before the agent finishes connecting are queued (bounded) and flushed immediately on tunnel attach.
     - Both text (JSON-RPC 2.0) and binary (6-byte framed chunks) messages are forwarded verbatim.
     - Closing either side closes the other cleanly (propagating `exec.cancel` / socket teardown).
   - Response to the client upgrade includes `X-Cloudbuild-Routed-To: <node_id>` (or `container:<image>`) so clients can display which machine is running their build.

## 6. Security

- All mesh endpoints (`/mesh/agent`, `/mesh/session/:id`, `/mesh/nodes`, `/mesh/route-preview`, `/ws`, `/mcp`) fail closed behind `authorizeRequest` (Cloudflare Access + Bearer token).
- Session IDs are 128-bit CSPRNG UUIDs, single-use, bound to the target `node_id`, and expire after 15 seconds if unclaimed.
- Sensitive signing credentials (e.g. Apple Keychain on `mac-01`) never leave the agent; only the declared capability tag (`ios-signing`) is advertised to the Hub.

## 7. Persistence & MCP Tools

KeystoneDB (`"cloudbuild"` table) stores:
- `["mesh", "node", nodeId]` → latest `MeshNodeRecord` (capabilities, last telemetry, online flag, `lastSeenAt`, `totalJobs`).
- Existing `["build", workspaceId, startedAt, sessionId]` records gain `routedTo: string` (e.g. `node:mac-01` or `container:rust-stable`).

`/mcp` adds:
- `list_nodes`: live online/offline fleet with capabilities, GPUs, RAM, load, and warm workspaces.
- `get_node`: detailed telemetry & capabilities for one `node_id`.
- `route_preview`: dry-run the router for a set of constraints and explain why a node (or container) was chosen or rejected.
