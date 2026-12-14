import type { NodeCapabilities, NodeTelemetry } from "./mesh-router.ts";

/** Minimal Workers RPC surface for a bound KeystoneDB service (`env.KEYSTONE`). */
export type TupleItem = null | boolean | number | string | readonly TupleItem[];
export type TupleKey = readonly TupleItem[];
export type JsonValue =
  | null
  | boolean
  | number
  | string
  | readonly JsonValue[]
  | { readonly [key: string]: JsonValue };

export interface KeystoneTableRpc {
  get(
    key: TupleKey,
  ): Promise<{ readonly found: true; readonly value: JsonValue } | { readonly found: false }>;
  put(key: TupleKey, value: JsonValue, options?: { ttlMs?: number }): Promise<unknown>;
  scan(
    prefix: TupleKey,
    options?: { limit?: number; direction?: "asc" | "desc" },
  ): Promise<{
    readonly entries: ReadonlyArray<{ readonly key: TupleKey; readonly value: JsonValue }>;
    readonly cursor: string | null;
  }>;
  count(prefix: TupleKey): Promise<{ readonly count: number }>;
}

export interface KeystoneServiceRpc {
  open(table: string): KeystoneTableRpc;
}

export interface WorkspaceRecord {
  readonly workspaceId: string;
  readonly imageName: string;
  readonly instance: string;
  readonly totalSessions: number;
  readonly firstSeenAt: string;
  readonly lastSeenAt: string;
  readonly lastSnapshotAt: string | null;
}

export interface BuildSessionRecord {
  readonly sessionId: string;
  readonly workspaceId: string;
  readonly imageName: string;
  readonly instance: string;
  readonly startedAt: string;
  readonly coldStart: boolean;
  readonly restoredSnapshot: boolean;
  readonly routedTo?: string | undefined;
}

export interface MeshNodeRecord {
  readonly nodeId: string;
  readonly online: boolean;
  readonly capabilities: NodeCapabilities;
  readonly telemetry: NodeTelemetry | null;
  readonly connectedAt: string | null;
  readonly lastSeenAt: string;
  readonly totalJobs: number;
}

const TABLE_NAME = "cloudbuild";
const RETENTION_MS = 30 * 24 * 60 * 60 * 1000; // 30 days

function openTable(keystone: KeystoneServiceRpc | undefined): KeystoneTableRpc | null {
  if (!keystone) return null;
  return keystone.open(TABLE_NAME);
}

export async function recordBuildSession(
  keystone: KeystoneServiceRpc | undefined,
  session: BuildSessionRecord,
): Promise<void> {
  const db = openTable(keystone);
  if (!db) return;

  const existing = await db.get(["workspace", session.workspaceId]);
  const prev = existing.found ? (existing.value as unknown as WorkspaceRecord) : null;
  const wsRecord: WorkspaceRecord = {
    workspaceId: session.workspaceId,
    imageName: session.imageName,
    instance: session.instance,
    totalSessions: (prev?.totalSessions ?? 0) + 1,
    firstSeenAt: prev?.firstSeenAt ?? session.startedAt,
    lastSeenAt: session.startedAt,
    lastSnapshotAt: prev?.lastSnapshotAt ?? null,
  };

  const payload = session as unknown as JsonValue;
  await Promise.all([
    db.put(["workspace", session.workspaceId], wsRecord as unknown as JsonValue),
    db.put(["build", session.workspaceId, session.startedAt, session.sessionId], payload, {
      ttlMs: RETENTION_MS,
    }),
    db.put(["recent", session.startedAt, session.sessionId], payload, {
      ttlMs: RETENTION_MS,
    }),
    db.put(["session", session.sessionId], payload, {
      ttlMs: RETENTION_MS,
    }),
  ]);
}

export async function recordWorkspaceSnapshot(
  keystone: KeystoneServiceRpc | undefined,
  workspaceId: string,
  imageName: string,
  savedAtIso: string,
): Promise<void> {
  const db = openTable(keystone);
  if (!db) return;

  const existing = await db.get(["workspace", workspaceId]);
  const prev = existing.found ? (existing.value as unknown as WorkspaceRecord) : null;
  const wsRecord: WorkspaceRecord = {
    workspaceId,
    imageName,
    instance: prev?.instance ?? "standard-4",
    totalSessions: prev?.totalSessions ?? 0,
    firstSeenAt: prev?.firstSeenAt ?? savedAtIso,
    lastSeenAt: prev?.lastSeenAt ?? savedAtIso,
    lastSnapshotAt: savedAtIso,
  };
  await db.put(["workspace", workspaceId], wsRecord as unknown as JsonValue);
}

export async function listWorkspaces(
  keystone: KeystoneServiceRpc | undefined,
  limit = 50,
): Promise<WorkspaceRecord[]> {
  const db = openTable(keystone);
  if (!db) return [];
  const res = await db.scan(["workspace"], { limit: clampLimit(limit), direction: "asc" });
  return res.entries.map((e) => e.value as unknown as WorkspaceRecord);
}

export async function listBuilds(
  keystone: KeystoneServiceRpc | undefined,
  opts: { workspaceId?: string; limit?: number } = {},
): Promise<BuildSessionRecord[]> {
  const db = openTable(keystone);
  if (!db) return [];
  const prefix: TupleKey = opts.workspaceId ? ["build", opts.workspaceId] : ["recent"];
  const res = await db.scan(prefix, {
    limit: clampLimit(opts.limit ?? 25),
    direction: "desc",
  });
  return res.entries.map((e) => e.value as unknown as BuildSessionRecord);
}

export async function getBuildSession(
  keystone: KeystoneServiceRpc | undefined,
  sessionId: string,
): Promise<BuildSessionRecord | null> {
  const db = openTable(keystone);
  if (!db) return null;
  const res = await db.get(["session", sessionId]);
  if (!res.found) return null;
  return res.value as unknown as BuildSessionRecord;
}

export async function getBuildStats(keystone: KeystoneServiceRpc | undefined): Promise<{
  keystoneConnected: boolean;
  workspaceCount: number;
  buildCount: number;
  recentWorkspaces: WorkspaceRecord[];
}> {
  const db = openTable(keystone);
  if (!db) {
    return {
      keystoneConnected: false,
      workspaceCount: 0,
      buildCount: 0,
      recentWorkspaces: [],
    };
  }
  const [wsCount, buildCount, recentWorkspaces] = await Promise.all([
    db.count(["workspace"]),
    db.count(["recent"]),
    listWorkspaces(keystone, 20),
  ]);
  return {
    keystoneConnected: true,
    workspaceCount: wsCount.count,
    buildCount: buildCount.count,
    recentWorkspaces,
  };
}

export async function recordMeshNode(
  keystone: KeystoneServiceRpc | undefined,
  node: {
    nodeId: string;
    online: boolean;
    capabilities: NodeCapabilities;
    telemetry: NodeTelemetry | null;
    connectedAt: string | null;
    lastSeenAt: string;
    incrementJobs?: boolean;
  },
): Promise<MeshNodeRecord | null> {
  const db = openTable(keystone);
  if (!db) return null;

  const existing = await db.get(["mesh", "node", node.nodeId]);
  const prev = existing.found ? (existing.value as unknown as MeshNodeRecord) : null;
  const record: MeshNodeRecord = {
    nodeId: node.nodeId,
    online: node.online,
    capabilities: node.capabilities,
    telemetry: node.telemetry ?? prev?.telemetry ?? null,
    connectedAt: node.online ? (node.connectedAt ?? prev?.connectedAt ?? node.lastSeenAt) : null,
    lastSeenAt: node.lastSeenAt,
    totalJobs: (prev?.totalJobs ?? 0) + (node.incrementJobs ? 1 : 0),
  };
  await db.put(["mesh", "node", node.nodeId], record as unknown as JsonValue);
  return record;
}

export async function listMeshNodes(
  keystone: KeystoneServiceRpc | undefined,
  limit = 100,
): Promise<MeshNodeRecord[]> {
  const db = openTable(keystone);
  if (!db) return [];
  const res = await db.scan(["mesh", "node"], { limit: clampLimit(limit), direction: "asc" });
  return res.entries.map((e) => e.value as unknown as MeshNodeRecord);
}

export async function getMeshNode(
  keystone: KeystoneServiceRpc | undefined,
  nodeId: string,
): Promise<MeshNodeRecord | null> {
  const db = openTable(keystone);
  if (!db) return null;
  const res = await db.get(["mesh", "node", nodeId]);
  if (!res.found) return null;
  return res.value as unknown as MeshNodeRecord;
}

export interface ClusterConfig {
  readonly clusterOverflowRatio: number;
  readonly nodeOverloadRatio: number;
  readonly warmMaxLoadRatio: number;
  readonly allowCloudOverflow: boolean;
  readonly maxCloudContainers: number | null;
  readonly maxJobTimeoutSecs: number;
  readonly defaultCloudImage: "rust-stable" | "bun-vite";
  readonly updatedAt: string | null;
}

export interface ClusterConfigPatch {
  clusterOverflowRatio?: number;
  nodeOverloadRatio?: number;
  warmMaxLoadRatio?: number;
  allowCloudOverflow?: boolean;
  maxCloudContainers?: number | null;
  maxJobTimeoutSecs?: number;
  defaultCloudImage?: "rust-stable" | "bun-vite";
}

export const DEFAULT_CLUSTER_CONFIG: ClusterConfig = {
  clusterOverflowRatio: 0.85,
  nodeOverloadRatio: 1.25,
  warmMaxLoadRatio: 0.8,
  allowCloudOverflow: true,
  maxCloudContainers: null,
  maxJobTimeoutSecs: 1800,
  defaultCloudImage: "rust-stable",
  updatedAt: null,
};

function clampFinite(value: unknown, min: number, max: number, fallback: number): number {
  if (typeof value !== "number" || !Number.isFinite(value)) return fallback;
  return Math.round(Math.min(max, Math.max(min, value)) * 100) / 100;
}

export function normalizeClusterConfig(
  patch: Partial<ClusterConfigPatch> | null | undefined,
  base: ClusterConfig = DEFAULT_CLUSTER_CONFIG,
  updatedAt?: string | null,
): ClusterConfig {
  const p = patch ?? {};
  const maxCloudRaw = p.maxCloudContainers;
  let maxCloudContainers = base.maxCloudContainers;
  if (maxCloudRaw === null) {
    maxCloudContainers = null;
  } else if (typeof maxCloudRaw === "number" && Number.isFinite(maxCloudRaw)) {
    maxCloudContainers = Math.min(256, Math.max(1, Math.floor(maxCloudRaw)));
  }

  const maxTimeoutRaw = p.maxJobTimeoutSecs;
  const maxJobTimeoutSecs =
    typeof maxTimeoutRaw === "number" && Number.isFinite(maxTimeoutRaw)
      ? Math.min(14_400, Math.max(30, Math.floor(maxTimeoutRaw)))
      : base.maxJobTimeoutSecs;

  const defaultCloudImage =
    p.defaultCloudImage === "bun-vite" || p.defaultCloudImage === "rust-stable"
      ? p.defaultCloudImage
      : base.defaultCloudImage;

  return {
    clusterOverflowRatio: clampFinite(
      p.clusterOverflowRatio,
      0.5,
      1.5,
      base.clusterOverflowRatio,
    ),
    nodeOverloadRatio: clampFinite(p.nodeOverloadRatio, 0.8, 4.0, base.nodeOverloadRatio),
    warmMaxLoadRatio: clampFinite(p.warmMaxLoadRatio, 0.0, 1.0, base.warmMaxLoadRatio),
    allowCloudOverflow:
      typeof p.allowCloudOverflow === "boolean"
        ? p.allowCloudOverflow
        : base.allowCloudOverflow,
    maxCloudContainers,
    maxJobTimeoutSecs,
    defaultCloudImage,
    updatedAt: updatedAt !== undefined ? updatedAt : base.updatedAt,
  };
}

export async function getClusterConfig(
  keystone: KeystoneServiceRpc | undefined,
): Promise<ClusterConfig> {
  const db = openTable(keystone);
  if (!db) return DEFAULT_CLUSTER_CONFIG;
  try {
    const res = await db.get(["config", "cluster"]);
    if (!res.found || !res.value || typeof res.value !== "object") {
      return DEFAULT_CLUSTER_CONFIG;
    }
    const raw = res.value as Record<string, unknown>;
    return normalizeClusterConfig(
      raw as Partial<ClusterConfigPatch>,
      DEFAULT_CLUSTER_CONFIG,
      typeof raw.updatedAt === "string" ? raw.updatedAt : null,
    );
  } catch {
    return DEFAULT_CLUSTER_CONFIG;
  }
}

export async function setClusterConfig(
  keystone: KeystoneServiceRpc | undefined,
  patch: ClusterConfigPatch,
): Promise<ClusterConfig> {
  const current = await getClusterConfig(keystone);
  const next = normalizeClusterConfig(patch, current, new Date().toISOString());
  const db = openTable(keystone);
  if (db) {
    await db.put(["config", "cluster"], next as unknown as JsonValue);
  }
  return next;
}

function clampLimit(n: number): number {
  if (!Number.isFinite(n) || n < 1) return 1;
  return Math.min(Math.floor(n), 100);
}
