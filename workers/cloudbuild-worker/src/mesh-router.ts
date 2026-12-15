export type OsKind = "linux" | "macos" | "windows";
export type ArchKind = "x86_64" | "aarch64";
export type FallbackPolicy = "container" | "none";

export interface GpuInfo {
  readonly vendor: string;
  readonly model: string;
  readonly vram_mb?: number | undefined;
}

export interface StorageCapability {
  readonly url: string;
  readonly max_bytes: number;
  readonly used_bytes?: number | undefined;
}

export interface RelayCapability {
  readonly url: string;
  readonly upstream: string;
  readonly caching?: boolean | undefined;
}

export interface NodeCapabilities {
  readonly node_id: string;
  readonly hostname: string;
  readonly os: OsKind;
  readonly arch: ArchKind;
  readonly cpu_cores: number;
  readonly total_memory_mb: number;
  readonly gpus: readonly GpuInfo[];
  readonly toolchains: readonly string[];
  readonly tags: readonly string[];
  readonly properties?: Record<string, string> | undefined;
  readonly max_concurrency: number;
  readonly protocol_version: number;
  readonly committed_cores?: number | undefined;
  readonly committed_memory_mb?: number | undefined;
  readonly min_free_ram_mb?: number | undefined;
  readonly max_load_ratio?: number | undefined;
  readonly low_priority?: boolean | undefined;
  readonly storage?: StorageCapability | undefined;
  readonly relay?: RelayCapability | undefined;
}

export type CapabilityProbe =
  | {
      readonly name: string;
      readonly kind: "which";
      readonly bin: string;
      readonly min_version?: string | undefined;
      readonly timeout_ms?: number | undefined;
      readonly ttl_secs?: number | undefined;
    }
  | {
      readonly name: string;
      readonly kind: "command";
      readonly bin: string;
      readonly args: readonly string[];
      readonly min_version?: string | undefined;
      readonly timeout_ms?: number | undefined;
      readonly ttl_secs?: number | undefined;
    }
  | {
      readonly name: string;
      readonly kind: "shell";
      readonly shell: string;
      readonly script: string;
      readonly min_version?: string | undefined;
      readonly timeout_ms?: number | undefined;
      readonly ttl_secs?: number | undefined;
    }
  | {
      readonly name: string;
      readonly kind: "file";
      readonly path: string;
      readonly min_version?: string | undefined;
      readonly timeout_ms?: number | undefined;
      readonly ttl_secs?: number | undefined;
    };

export interface ProbeOutcome {
  readonly name: string;
  readonly matched: boolean;
  readonly value?: string | undefined;
  readonly version?: string | undefined;
  readonly reason?: string | undefined;
  readonly duration_ms: number;
}

export interface NodeTelemetry {
  readonly load_avg_1m: number;
  readonly free_memory_mb: number;
  readonly disk_free_gb: number;
  readonly active_jobs: number;
  readonly warm_workspaces: readonly string[];
  readonly uptime_secs: number;
}

export interface LiveNodeView {
  readonly node_id: string;
  readonly online: boolean;
  readonly capabilities: NodeCapabilities;
  readonly telemetry: NodeTelemetry | null;
  readonly connected_at: string | null;
  readonly last_seen_at: string;
  readonly last_heartbeat_ms: number;
  readonly total_jobs: number;
}

export interface RouteConstraints {
  readonly node?: string | undefined;
  readonly require_tags: readonly string[];
  readonly min_versions?: Record<string, string> | undefined;
  readonly probes?: readonly CapabilityProbe[] | undefined;
  readonly os?: OsKind | undefined;
  readonly arch?: ArchKind | undefined;
  readonly gpu: boolean;
  readonly min_memory_mb?: number | undefined;
  readonly fallback: FallbackPolicy;
  readonly avoid_node?: string | undefined;
}

export type RouteDecision =
  | {
      readonly kind: "agent";
      readonly node_id: string;
      readonly score: number;
      readonly reason: string;
    }
  | {
      readonly kind: "container";
      readonly reason: string;
    }
  | {
      readonly kind: "reject";
      readonly status: number;
      readonly reason: string;
    };

export const NODE_ID_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;
export const CAPABILITY_TAG_RE = /^[a-z0-9][a-z0-9._:/-]{0,63}$/;
export const HEARTBEAT_STALE_MS = 45_000;

const CONTAINER_BUILTIN_TAGS = new Set<string>([
  "linux",
  "x86_64",
  "cargo",
  "rustc",
  "rust",
  "bun",
  "node",
  "vite",
  "container",
]);

export function parseOsKind(raw: string | null | undefined): OsKind | undefined {
  if (!raw) return undefined;
  const v = raw.trim().toLowerCase();
  if (v === "linux") return "linux";
  if (v === "macos" || v === "darwin" || v === "osx") return "macos";
  if (v === "windows" || v === "win32") return "windows";
  return undefined;
}

export function parseArchKind(raw: string | null | undefined): ArchKind | undefined {
  if (!raw) return undefined;
  const v = raw.trim().toLowerCase();
  if (v === "x86_64" || v === "amd64") return "x86_64";
  if (v === "aarch64" || v === "arm64") return "aarch64";
  return undefined;
}

const ALLOWED_PROBE_SHELLS = new Set(["sh", "bash", "zsh", "pwsh", "powershell", "cmd"]);
export const DEFAULT_PROBE_TTL_SECS = 600;
export const NEGATIVE_PROBE_TTL_SECS = 120;

export function probeRequiredShellTag(probe: CapabilityProbe): string | null {
  if (probe.kind !== "shell") return null;
  return `shell:${probe.shell.trim().toLowerCase()}`;
}

export function probeCacheKey(probe: CapabilityProbe): string {
  switch (probe.kind) {
    case "which":
      return `which:${probe.name}:${probe.bin}`;
    case "command":
      return `cmd:${probe.name}:${probe.bin}:${JSON.stringify(probe.args)}`;
    case "shell":
      return `shell:${probe.name}:${probe.shell}:${probe.script}`;
    case "file":
      return `file:${probe.name}:${probe.path}`;
  }
}

export function nodeHasShellPrereq(cap: NodeCapabilities, probe: CapabilityProbe): boolean {
  const req = probeRequiredShellTag(probe);
  if (!req) return true;
  const shellName = req.slice("shell:".length);
  const tagSet = new Set([
    ...cap.tags.map((t) => t.toLowerCase()),
    ...cap.toolchains.map((t) => t.toLowerCase()),
  ]);
  if (tagSet.has(req) || tagSet.has(shellName)) return true;
  // Backward-compatibility with older daemons before `shell:*` tags were emitted:
  if (cap.os !== "windows" && (shellName === "sh" || shellName === "bash")) {
    return true;
  }
  if (cap.os === "windows" && (shellName === "cmd" || shellName === "powershell")) {
    return true;
  }
  return false;
}

export function versionSatisfiesMin(actual: string | undefined, min: string): boolean {
  if (!actual) return false;
  const parseTuple = (s: string): [number, number, number] | null => {
    const core = s.trim().replace(/^[vV]/, "").split(/[-+]/)[0] ?? "";
    const parts = core.split(".");
    if (parts.length === 0 || parts.length > 3) return null;
    const nums = parts.map((p) => (/^\d+$/.test(p) ? Number(p) : Number.NaN));
    if (nums.some((n) => !Number.isFinite(n))) return null;
    return [nums[0] ?? 0, nums[1] ?? 0, nums[2] ?? 0];
  };
  const a = parseTuple(actual);
  const b = parseTuple(min);
  if (!a || !b) return false;
  if (a[0] !== b[0]) return a[0] > b[0];
  if (a[1] !== b[1]) return a[1] > b[1];
  return a[2] >= b[2];
}

export function parseProbesList(
  raw: unknown,
): { ok: true; probes: CapabilityProbe[] } | { ok: false; error: string } {
  if (!Array.isArray(raw)) {
    return { ok: false, error: "probes must be an array" };
  }
  if (raw.length > 16) {
    return { ok: false, error: "at most 16 probes per request" };
  }
  const out: CapabilityProbe[] = [];
  for (const item of raw) {
    if (!item || typeof item !== "object") {
      return { ok: false, error: "each probe must be an object" };
    }
    const obj = item as Record<string, unknown>;
    const rawName = typeof obj.name === "string" ? obj.name.trim().toLowerCase() : "";
    if (!rawName || !CAPABILITY_TAG_RE.test(rawName)) {
      return { ok: false, error: `invalid probe capability name "${rawName}"` };
    }
    const kind = typeof obj.kind === "string" ? obj.kind.trim().toLowerCase() : "";
    const minVersion =
      typeof obj.min_version === "string" && obj.min_version.trim()
        ? obj.min_version.trim()
        : undefined;
    const timeoutMs =
      typeof obj.timeout_ms === "number" && Number.isFinite(obj.timeout_ms)
        ? Math.max(250, Math.min(Math.floor(obj.timeout_ms), 10_000))
        : undefined;
    const ttlSecs =
      typeof obj.ttl_secs === "number" && Number.isFinite(obj.ttl_secs)
        ? Math.max(10, Math.min(Math.floor(obj.ttl_secs), 86_400))
        : undefined;

    if (kind === "which") {
      const bin = typeof obj.bin === "string" ? obj.bin.trim() : "";
      if (!bin) return { ok: false, error: `probe "${rawName}" missing bin` };
      out.push({ name: rawName, kind: "which", bin, min_version: minVersion, timeout_ms: timeoutMs, ttl_secs: ttlSecs });
    } else if (kind === "command") {
      const bin = typeof obj.bin === "string" ? obj.bin.trim() : "";
      if (!bin) return { ok: false, error: `probe "${rawName}" missing bin` };
      const args = Array.isArray(obj.args)
        ? obj.args.filter((a): a is string => typeof a === "string")
        : [];
      out.push({ name: rawName, kind: "command", bin, args, min_version: minVersion, timeout_ms: timeoutMs, ttl_secs: ttlSecs });
    } else if (kind === "shell") {
      const shell = (typeof obj.shell === "string" && obj.shell.trim() ? obj.shell : "sh")
        .trim()
        .toLowerCase();
      if (!ALLOWED_PROBE_SHELLS.has(shell)) {
        return { ok: false, error: `probe "${rawName}" uses unsupported shell "${shell}"` };
      }
      const script = typeof obj.script === "string" ? obj.script.trim() : "";
      if (!script) return { ok: false, error: `probe "${rawName}" missing script` };
      out.push({ name: rawName, kind: "shell", shell, script, min_version: minVersion, timeout_ms: timeoutMs, ttl_secs: ttlSecs });
    } else if (kind === "file") {
      const path = typeof obj.path === "string" ? obj.path.trim() : "";
      if (!path) return { ok: false, error: `probe "${rawName}" missing path` };
      out.push({ name: rawName, kind: "file", path, min_version: minVersion, timeout_ms: timeoutMs, ttl_secs: ttlSecs });
    } else {
      return { ok: false, error: `probe "${rawName}" has unsupported kind "${kind}"` };
    }
  }
  return { ok: true, probes: out };
}

function decodeBase64UrlToUtf8(b64u: string): string | null {
  try {
    const padded = b64u.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (b64u.length % 4)) % 4);
    const bin = atob(padded);
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) {
      bytes[i] = bin.charCodeAt(i);
    }
    return new TextDecoder().decode(bytes);
  } catch {
    return null;
  }
}

export function encodeProbesHeader(probes: readonly CapabilityProbe[]): string {
  const bytes = new TextEncoder().encode(JSON.stringify(probes));
  let bin = "";
  for (let i = 0; i < bytes.length; i++) {
    bin += String.fromCharCode(bytes[i]!);
  }
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

export function parseFallbackPolicy(raw: string | null | undefined): FallbackPolicy {
  if (!raw) return "container";
  return raw.trim().toLowerCase() === "none" ? "none" : "container";
}

export function parseConstraintsFromHeaders(
  headers: Headers,
): { ok: true; constraints: RouteConstraints } | { ok: false; error: string } {
  const rawNode = headers.get("X-Cloudbuild-Node")?.trim();
  if (rawNode && !NODE_ID_RE.test(rawNode)) {
    return { ok: false, error: `invalid X-Cloudbuild-Node "${rawNode}"` };
  }

  const rawOs = headers.get("X-Cloudbuild-Os")?.trim();
  const os = rawOs ? parseOsKind(rawOs) : undefined;
  if (rawOs && !os) {
    return { ok: false, error: `invalid X-Cloudbuild-Os "${rawOs}" (expected linux, macos, windows)` };
  }

  const rawArch = headers.get("X-Cloudbuild-Arch")?.trim();
  const arch = rawArch ? parseArchKind(rawArch) : undefined;
  if (rawArch && !arch) {
    return { ok: false, error: `invalid X-Cloudbuild-Arch "${rawArch}" (expected x86_64, aarch64)` };
  }

  const requireTags: string[] = [];
  const rawRequire = headers.get("X-Cloudbuild-Require");
  if (rawRequire) {
    for (const part of rawRequire.split(",")) {
      const tag = part.trim().toLowerCase();
      if (!tag) continue;
      if (!CAPABILITY_TAG_RE.test(tag)) {
        return { ok: false, error: `invalid capability tag "${tag}" in X-Cloudbuild-Require` };
      }
      if (!requireTags.includes(tag)) {
        requireTags.push(tag);
      }
    }
  }

  const rawGpu = headers.get("X-Cloudbuild-Gpu")?.trim().toLowerCase();
  const gpu = rawGpu === "1" || rawGpu === "true" || rawGpu === "yes";

  const rawMinRam = headers.get("X-Cloudbuild-Min-Ram-Mb")?.trim();
  let minMemoryMb: number | undefined;
  if (rawMinRam) {
    const parsed = Number(rawMinRam);
    if (!Number.isFinite(parsed) || parsed <= 0) {
      return { ok: false, error: `invalid X-Cloudbuild-Min-Ram-Mb "${rawMinRam}"` };
    }
    minMemoryMb = Math.floor(parsed);
  }

  const fallback = parseFallbackPolicy(headers.get("X-Cloudbuild-Fallback"));
  const rawAvoid = headers.get("X-Cloudbuild-Avoid-Node")?.trim();

  const minVersions: Record<string, string> = {};
  const rawMinVersions = headers.get("X-Cloudbuild-Min-Versions");
  if (rawMinVersions) {
    for (const part of rawMinVersions.split(",")) {
      const idx = part.indexOf("=");
      if (idx <= 0) continue;
      const cap = part.slice(0, idx).trim().toLowerCase();
      const ver = part.slice(idx + 1).trim();
      if (!CAPABILITY_TAG_RE.test(cap) || !ver) {
        return { ok: false, error: `invalid entry "${part}" in X-Cloudbuild-Min-Versions` };
      }
      minVersions[cap] = ver;
      if (!requireTags.includes(cap)) {
        requireTags.push(cap);
      }
    }
  }

  let probes: CapabilityProbe[] | undefined;
  const rawProbes = headers.get("X-Cloudbuild-Probes")?.trim();
  if (rawProbes) {
    const decoded = rawProbes.startsWith("[") ? rawProbes : decodeBase64UrlToUtf8(rawProbes);
    if (!decoded) {
      return { ok: false, error: "invalid base64url in X-Cloudbuild-Probes" };
    }
    let parsedJson: unknown;
    try {
      parsedJson = JSON.parse(decoded);
    } catch {
      return { ok: false, error: "invalid JSON in X-Cloudbuild-Probes" };
    }
    const parsedProbes = parseProbesList(parsedJson);
    if (!parsedProbes.ok) {
      return { ok: false, error: `X-Cloudbuild-Probes: ${parsedProbes.error}` };
    }
    probes = parsedProbes.probes;
    for (const p of probes) {
      if (!requireTags.includes(p.name)) {
        requireTags.push(p.name);
      }
      if (p.min_version && !minVersions[p.name]) {
        minVersions[p.name] = p.min_version;
      }
    }
  }

  return {
    ok: true,
    constraints: {
      node: rawNode || undefined,
      require_tags: requireTags,
      min_versions: Object.keys(minVersions).length > 0 ? minVersions : undefined,
      probes: probes && probes.length > 0 ? probes : undefined,
      os,
      arch,
      gpu,
      min_memory_mb: minMemoryMb,
      fallback,
      avoid_node: rawAvoid && NODE_ID_RE.test(rawAvoid) ? rawAvoid : undefined,
    },
  };
}

export function parseConstraintsFromObject(
  input: Record<string, unknown>,
): { ok: true; constraints: RouteConstraints } | { ok: false; error: string } {
  const headers = new Headers();
  if (typeof input.node === "string" && input.node) {
    headers.set("X-Cloudbuild-Node", input.node);
  }
  if (typeof input.os === "string" && input.os) {
    headers.set("X-Cloudbuild-Os", input.os);
  }
  if (typeof input.arch === "string" && input.arch) {
    headers.set("X-Cloudbuild-Arch", input.arch);
  }
  if (Array.isArray(input.require_tags)) {
    const tags = input.require_tags.filter((t): t is string => typeof t === "string");
    if (tags.length > 0) {
      headers.set("X-Cloudbuild-Require", tags.join(","));
    }
  } else if (typeof input.require === "string" && input.require) {
    headers.set("X-Cloudbuild-Require", input.require);
  }
  if (input.gpu === true) {
    headers.set("X-Cloudbuild-Gpu", "true");
  }
  if (typeof input.min_memory_mb === "number") {
    headers.set("X-Cloudbuild-Min-Ram-Mb", String(input.min_memory_mb));
  }
  if (typeof input.fallback === "string" && input.fallback) {
    headers.set("X-Cloudbuild-Fallback", input.fallback);
  }
  if (input.min_versions && typeof input.min_versions === "object") {
    const entries = Object.entries(input.min_versions as Record<string, unknown>)
      .filter(([, v]) => typeof v === "string" && v.trim().length > 0)
      .map(([k, v]) => `${k}=${(v as string).trim()}`);
    if (entries.length > 0) {
      headers.set("X-Cloudbuild-Min-Versions", entries.join(","));
    }
  }
  if (Array.isArray(input.probes) && input.probes.length > 0) {
    const parsedProbes = parseProbesList(input.probes);
    if (!parsedProbes.ok) {
      return { ok: false, error: parsedProbes.error };
    }
    headers.set("X-Cloudbuild-Probes", encodeProbesHeader(parsedProbes.probes));
  }
  return parseConstraintsFromHeaders(headers);
}

export function nodeSatisfiesConstraints(
  node: LiveNodeView,
  constraints: RouteConstraints,
  nowMs: number,
): { ok: true } | { ok: false; reason: string } {
  if (!node.online) {
    return { ok: false, reason: "offline" };
  }
  if (nowMs - node.last_heartbeat_ms > HEARTBEAT_STALE_MS) {
    return { ok: false, reason: "heartbeat stale" };
  }

  const cap = node.capabilities;
  const tel = node.telemetry;

  if (constraints.node && cap.node_id !== constraints.node) {
    return { ok: false, reason: `node_id != ${constraints.node}` };
  }
  if (constraints.os && cap.os !== constraints.os) {
    return { ok: false, reason: `os ${cap.os} != ${constraints.os}` };
  }
  if (constraints.arch && cap.arch !== constraints.arch) {
    return { ok: false, reason: `arch ${cap.arch} != ${constraints.arch}` };
  }

  const normalizedTags = new Set<string>([
    ...cap.tags.map((t) => t.toLowerCase()),
    ...cap.toolchains.map((t) => t.toLowerCase()),
    cap.os,
    cap.arch,
  ]);
  if (cap.gpus.length > 0) {
    normalizedTags.add("gpu");
  }

  if (constraints.gpu && cap.gpus.length === 0 && !normalizedTags.has("gpu")) {
    return { ok: false, reason: "no GPU available" };
  }

  for (const reqTag of constraints.require_tags) {
    if (!normalizedTags.has(reqTag.toLowerCase())) {
      return { ok: false, reason: `missing capability "${reqTag}"` };
    }
  }

  if (constraints.min_versions) {
    const props = cap.properties ?? {};
    for (const [capName, minVer] of Object.entries(constraints.min_versions)) {
      const actual = props[capName] ?? props[capName.toLowerCase()];
      if (!versionSatisfiesMin(actual, minVer)) {
        return {
          ok: false,
          reason: actual
            ? `${capName} version ${actual} < ${minVer}`
            : `${capName} version unknown (need >= ${minVer})`,
        };
      }
    }
  }

  if (
    cap.min_free_ram_mb !== undefined &&
    cap.min_free_ram_mb > 0 &&
    tel &&
    tel.free_memory_mb > 0 &&
    tel.free_memory_mb < cap.min_free_ram_mb
  ) {
    return {
      ok: false,
      reason: `free RAM ${tel.free_memory_mb} MiB below node reserve ${cap.min_free_ram_mb} MiB`,
    };
  }

  if (constraints.min_memory_mb !== undefined) {
    const effectiveTotalRam =
      cap.committed_memory_mb !== undefined && cap.committed_memory_mb > 0
        ? Math.min(cap.total_memory_mb, cap.committed_memory_mb)
        : cap.total_memory_mb;
    if (effectiveTotalRam < constraints.min_memory_mb) {
      return {
        ok: false,
        reason: `committed RAM ${effectiveTotalRam} MiB < ${constraints.min_memory_mb} MiB`,
      };
    }
    if (tel && tel.free_memory_mb < constraints.min_memory_mb * 0.5) {
      return {
        ok: false,
        reason: `free RAM ${tel.free_memory_mb} MiB too low for ${constraints.min_memory_mb} MiB`,
      };
    }
  }

  const activeJobs = tel?.active_jobs ?? 0;
  const maxConc = Math.max(1, cap.max_concurrency);
  if (activeJobs >= maxConc) {
    return { ok: false, reason: `busy (${activeJobs}/${maxConc} active jobs)` };
  }

  return { ok: true };
}

/**
 * Soft overload threshold (`load_avg_1m / cpu_cores`). Nodes above this ratio are deprioritized
 * behind healthy peers and only selected as a fallback when no healthy eligible node is available.
 */
export const OVERLOAD_LOAD_RATIO = 1.25;

/**
 * Cluster-wide cloud overflow threshold (`sum(load_avg_1m) / sum(cpu_cores)` across eligible
 * mesh peers). Once aggregate cluster load crosses this mark, any job that can run on
 * Cloudflare Containers defers to the cloud so local machines stay responsive for host-only work.
 */
export const CLUSTER_CLOUD_OVERFLOW_RATIO = 0.85;

export interface RoutingPolicy {
  readonly overloadLoadRatio?: number;
  readonly clusterOverflowRatio?: number;
  readonly warmMaxLoadRatio?: number;
  readonly allowCloudOverflow?: boolean;
  readonly maxCloudContainers?: number | null;
  readonly activeCloudContainers?: number;
}

export function nodeLoadRatio(node: LiveNodeView): number {
  const cores = Math.max(1, node.capabilities.cpu_cores);
  const load = Math.max(0, node.telemetry?.load_avg_1m ?? 0);
  return load / cores;
}

export function effectiveNodeOverloadRatio(
  node: LiveNodeView,
  clusterOverloadRatio = OVERLOAD_LOAD_RATIO,
): number {
  const nodeLimit = node.capabilities.max_load_ratio;
  if (typeof nodeLimit === "number" && Number.isFinite(nodeLimit) && nodeLimit > 0) {
    return Math.min(clusterOverloadRatio, nodeLimit);
  }
  return clusterOverloadRatio;
}

export function isNodeOverloaded(
  node: LiveNodeView,
  overloadRatio = OVERLOAD_LOAD_RATIO,
): boolean {
  return nodeLoadRatio(node) > effectiveNodeOverloadRatio(node, overloadRatio);
}

export function clusterLoadRatio(nodes: readonly LiveNodeView[]): number {
  let totalLoad = 0;
  let totalCores = 0;
  for (const node of nodes) {
    totalCores += Math.max(1, node.capabilities.cpu_cores);
    totalLoad += Math.max(0, node.telemetry?.load_avg_1m ?? 0);
  }
  return totalCores > 0 ? totalLoad / totalCores : 0;
}

export function scoreNode(
  node: LiveNodeView,
  workspaceId: string,
  warmMaxLoadRatio = 0.8,
): number {
  const cap = node.capabilities;
  const tel = node.telemetry;

  const loadRatio = nodeLoadRatio(node);
  // CPU headroom dominates routing: idle nodes earn +45, busy nodes drop linearly to 0 at 100%
  // load, and overloaded nodes (load > cores) take a steep negative penalty up to -120.
  const cpuScore =
    loadRatio <= 1 ? 45 * (1 - loadRatio) : -40 * Math.min(loadRatio - 1, 3);

  const maxConc = Math.max(1, cap.max_concurrency);
  const activeJobs = tel?.active_jobs ?? 0;
  const slotScore = 25 * clamp01((maxConc - activeJobs) / maxConc);

  const totalRam = Math.max(1, cap.total_memory_mb);
  const freeRam = tel?.free_memory_mb ?? totalRam * 0.5;
  const memScore = 15 * clamp01(freeRam / totalRam);

  // Warm workspace affinity breaks ties among healthy nodes, but never pins new work onto a
  // saturated host (>80% CPU load by default).
  const warmBonus =
    loadRatio <= warmMaxLoadRatio && tel?.warm_workspaces.includes(workspaceId) ? 15 : 0;

  return Math.round((cpuScore + slotScore + memScore + warmBonus) * 100) / 100;
}

export function canUseContainerFallback(constraints: RouteConstraints): {
  allowed: boolean;
  reason?: string;
} {
  if (constraints.fallback === "none") {
    return { allowed: false, reason: "container fallback disabled (--no-container)" };
  }
  if (constraints.node) {
    return { allowed: false, reason: `pinned to node "${constraints.node}"` };
  }
  if (constraints.gpu) {
    return { allowed: false, reason: "GPU requested (Cloudflare Containers have no GPU)" };
  }
  if (constraints.os && constraints.os !== "linux") {
    return { allowed: false, reason: `os "${constraints.os}" cannot run on Linux containers` };
  }
  if (constraints.arch && constraints.arch !== "x86_64") {
    return { allowed: false, reason: `arch "${constraints.arch}" cannot run on x86_64 containers` };
  }
  for (const tag of constraints.require_tags) {
    if (!CONTAINER_BUILTIN_TAGS.has(tag.toLowerCase())) {
      return {
        allowed: false,
        reason: `required capability "${tag}" is not provided by Cloudflare Containers`,
      };
    }
  }
  if (constraints.min_versions && Object.keys(constraints.min_versions).length > 0) {
    for (const capName of Object.keys(constraints.min_versions)) {
      if (!CONTAINER_BUILTIN_TAGS.has(capName.toLowerCase())) {
        return {
          allowed: false,
          reason: `required versioned capability "${capName}" is not provided by Cloudflare Containers`,
        };
      }
    }
  }
  return { allowed: true };
}

export function routeBuild(
  constraints: RouteConstraints,
  workspaceId: string,
  nodes: readonly LiveNodeView[],
  nowMs = Date.now(),
  policy?: RoutingPolicy,
): RouteDecision {
  const overloadRatio = policy?.overloadLoadRatio ?? OVERLOAD_LOAD_RATIO;
  const overflowRatio = policy?.clusterOverflowRatio ?? CLUSTER_CLOUD_OVERFLOW_RATIO;
  const warmMaxLoadRatio = policy?.warmMaxLoadRatio ?? 0.8;
  const allowCloudOverflow = policy?.allowCloudOverflow ?? true;
  const maxCloudContainers = policy?.maxCloudContainers ?? null;
  const activeCloudContainers = policy?.activeCloudContainers ?? 0;
  const cloudQuotaOk =
    maxCloudContainers === null || activeCloudContainers < maxCloudContainers;

  const eligible: Array<{ node: LiveNodeView; score: number }> = [];
  const rejections: string[] = [];

  for (const node of nodes) {
    const check = nodeSatisfiesConstraints(node, constraints, nowMs);
    if (check.ok) {
      eligible.push({ node, score: scoreNode(node, workspaceId, warmMaxLoadRatio) });
    } else {
      rejections.push(`${node.node_id}: ${check.reason}`);
    }
  }

  if (eligible.length > 0) {
    const avoid = constraints.avoid_node && !constraints.node ? constraints.avoid_node : undefined;
    const preferred = avoid ? eligible.filter((e) => e.node.node_id !== avoid) : eligible;
    const lastResort = avoid ? eligible.filter((e) => e.node.node_id === avoid) : [];

    if (preferred.length > 0) {
      // Soft-exclude overloaded peers (load / cores > overloadRatio) whenever any healthy peer is free.
      const healthy = preferred.filter((e) => !isNodeOverloaded(e.node, overloadRatio));
      const clusterRatio = clusterLoadRatio(preferred.map((e) => e.node));

      // Elastic cloud overflow: once the cluster crosses overflowRatio aggregate CPU load (or every
      // eligible peer is overloaded), defer any cloud-compatible job to Cloudflare Containers
      // so we never overcommit and starve host-only (macOS/Windows/GPU) workloads.
      if (
        allowCloudOverflow &&
        cloudQuotaOk &&
        (healthy.length === 0 || clusterRatio > overflowRatio)
      ) {
        const overflow = canUseContainerFallback(constraints);
        if (overflow.allowed) {
          const pct = Math.round(clusterRatio * 100);
          return {
            kind: "container",
            reason:
              healthy.length === 0
                ? `bursting to Cloudflare Container (all eligible mesh peers overloaded, cluster load ${pct}%)`
                : `bursting to Cloudflare Container (cluster load ${pct}% > ${Math.round(overflowRatio * 100)}% overflow threshold)`,
          };
        }
      }

      const pool = healthy.length > 0 ? healthy : preferred;
      pool.sort((a, b) => {
        if (b.score !== a.score) return b.score - a.score;
        return a.node.node_id.localeCompare(b.node.node_id);
      });
      const best = pool[0]!;
      const warm = best.node.telemetry?.warm_workspaces.includes(workspaceId)
        ? " (warm workspace)"
        : "";
      const loadNote = isNodeOverloaded(best.node, overloadRatio) ? " (overloaded fallback)" : "";
      return {
        kind: "agent",
        node_id: best.node.node_id,
        score: best.score,
        reason: `selected mesh node ${best.node.node_id} score=${best.score}${warm}${loadNote}`,
      };
    }

    // Only the requesting local node matched: prefer Cloudflare Container if allowed,
    // otherwise fall back to the local node as an absolute last resort.
    const fallback = canUseContainerFallback(constraints);
    if (fallback.allowed && cloudQuotaOk) {
      return {
        kind: "container",
        reason: `bursting to Cloudflare Container (avoiding local node ${avoid})`,
      };
    }
    if (lastResort.length > 0) {
      const best = lastResort[0]!;
      return {
        kind: "agent",
        node_id: best.node.node_id,
        score: best.score,
        reason: `last-resort local node ${best.node.node_id} (no other eligible peer)`,
      };
    }
  }

  const fallback = canUseContainerFallback(constraints);
  if (fallback.allowed) {
    if (!cloudQuotaOk) {
      return {
        kind: "reject",
        status: 503,
        reason: `cloud container limit reached (${activeCloudContainers}/${maxCloudContainers}) and no eligible mesh node`,
      };
    }
    const detail =
      nodes.length === 0
        ? "no mesh agents connected"
        : `no eligible mesh node (${rejections.slice(0, 4).join("; ")})`;
    return {
      kind: "container",
      reason: `bursting to Cloudflare Container (${detail})`,
    };
  }

  const onlineList = nodes
    .filter((n) => n.online && nowMs - n.last_heartbeat_ms <= HEARTBEAT_STALE_MS)
    .map((n) => `${n.node_id}[${n.capabilities.os}/${n.capabilities.arch}${n.capabilities.tags.length ? `:${n.capabilities.tags.join(",")}` : ""}]`);

  const summary =
    onlineList.length > 0
      ? `online nodes: ${onlineList.join(", ")}`
      : "no mesh nodes currently online";

  return {
    kind: "reject",
    status: 503,
    reason: `no eligible build node (${fallback.reason ?? "constraints unmet"}; ${summary}${rejections.length > 0 ? `; checked: ${rejections.slice(0, 5).join("; ")}` : ""})`,
  };
}

function clamp01(v: number): number {
  if (!Number.isFinite(v) || v <= 0) return 0;
  if (v >= 1) return 1;
  return v;
}
