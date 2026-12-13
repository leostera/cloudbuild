// What the ledger reports and the dashboard shows (RFD0003). Shared by the server and the UI, so
// neither depends on the other's code.

/** Blob namespaces: BLAKE3 packs (`b/`) and Bazel's SHA-256 CAS (`bazel/cas/`). */
export type BlobNamespace = "b" | "cas";
/** Root kinds: tree manifests (`m/`) and Bazel action results (`bazel/ac/`). */
export type RootKind = "tree" | "action";

/** Collection policy, parsed once from the Worker's text bindings. */
export type Policy = Readonly<{
  retentionMs: number;
  maxStorageBytes: number | null;
  graceMs: number;
}>;

export type CollectionRun = {
  startedAt: number;
  finishedAt: number;
  rootsExpired: number;
  blobsDeleted: number;
  bytesFreed: number;
};

export type LedgerStats = {
  now: number;
  complete: boolean;
  policy: Policy;
  nextCollectionAt: number | null;
  blobs: { ns: BlobNamespace; count: number; bytes: number }[];
  unreferenced: { count: number; bytes: number };
  roots: { kind: RootKind; count: number; bytes: number; hits: number }[];
  tools: { tool: string; roots: number; bytes: number; hits7d: number; misses7d: number; lastUsedAt: number | null }[];
  trees: {
    name: string;
    tool: string;
    manifestBytes: number;
    bytes: number;
    exclusiveBytes: number;
    blobs: number;
    hits: number;
    createdAt: number;
    lastUsedAt: number;
    expiresAt: number;
  }[];
  runs: CollectionRun[];
};

const isNumber = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v);

/** A collection run as the API returns it, or null when the value is not one. */
export function parseCollectionRun(value: unknown): CollectionRun | null {
  if (typeof value !== "object" || value === null) return null;
  if (!("startedAt" in value && "finishedAt" in value && "rootsExpired" in value && "blobsDeleted" in value && "bytesFreed" in value)) {
    return null;
  }
  const { startedAt, finishedAt, rootsExpired, blobsDeleted, bytesFreed } = value;
  if (isNumber(startedAt) && isNumber(finishedAt) && isNumber(rootsExpired) && isNumber(blobsDeleted) && isNumber(bytesFreed)) {
    return { startedAt, finishedAt, rootsExpired, blobsDeleted, bytesFreed };
  }
  return null;
}

/**
 * Whether a value from `/api/stats` (or embedded in the page) has the shape of LedgerStats. The
 * server is the same deployment, so this checks the structure the UI depends on, not every field.
 */
export function isLedgerStats(value: unknown): value is LedgerStats {
  if (typeof value !== "object" || value === null) return false;
  if (!("now" in value && "complete" in value && "policy" in value && "blobs" in value && "roots" in value)) return false;
  if (!("tools" in value && "trees" in value && "runs" in value && "unreferenced" in value)) return false;
  return (
    isNumber(value.now) &&
    typeof value.complete === "boolean" &&
    typeof value.policy === "object" &&
    value.policy !== null &&
    typeof value.unreferenced === "object" &&
    value.unreferenced !== null &&
    [value.blobs, value.roots, value.tools, value.trees, value.runs].every(Array.isArray)
  );
}
