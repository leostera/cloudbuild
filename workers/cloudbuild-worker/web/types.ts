export interface ClusterConfig {
  clusterOverflowRatio: number;
  nodeOverloadRatio: number;
  warmMaxLoadRatio: number;
  allowCloudOverflow: boolean;
  maxCloudContainers: number | null;
  maxJobTimeoutSecs: number;
  defaultCloudImage: "rust-stable" | "bun-vite";
  updatedAt: string | null;
}

export interface FleetNode {
  node_id: string;
  online: boolean;
  capabilities?: {
    os?: string;
    arch?: string;
    cpu_cores?: number;
    total_memory_mb?: number;
    max_concurrency?: number;
    tags?: string[];
    toolchains?: string[];
    roles?: string[];
    direct_url?: string;
    storage_max_bytes?: number;
    gpus?: Array<{ model?: string }>;
  };
  telemetry?: {
    active_jobs?: number;
    load_avg_1m?: number;
    free_memory_mb?: number;
    disk_free_gb?: number;
    uptime_secs?: number;
    warm_workspaces?: string[];
  } | null;
  total_jobs?: number;
  connected_at?: string | null;
  last_seen_at?: string;
}

export interface CloudContainerRecord {
  workspaceId?: string;
  instanceId?: string;
  activeSessions?: number;
  totalJobs?: number;
  startedAt?: string;
  lastSeenAt?: string;
}

export interface JobArtifact {
  path: string;
  size: number;
  sha256?: string;
  download_url?: string;
}

export interface JobRecord {
  job_id: string;
  status: "working" | "completed" | "failed" | "cancelled";
  command: string[];
  workspace_id?: string;
  routed_to?: string | null;
  status_message?: string;
  exit_code?: number | null;
  duration_ms?: number | null;
  created_at: string;
  updated_at?: string;
  finished_at?: string | null;
  artifacts?: JobArtifact[];
}

export interface BuildSessionRecord {
  sessionId: string;
  workspaceId: string;
  imageName: string;
  instance: string;
  startedAt: string;
  coldStart: boolean;
  restoredSnapshot: boolean;
  routedTo?: string;
}

export interface CacheStats {
  blobs: Array<{ bucket: string; count: number; bytes: number }>;
  tools: Array<{ tool: string; trees: number; hits7d: number; misses7d: number }>;
}

export interface McpToolDescriptor {
  name: string;
  description: string;
}

export interface OverviewResponse {
  now: string;
  origin: string;
  fleet: {
    totalNodes: number;
    onlineNodes: number;
    totalCores: number;
    totalRamMb: number;
    activeMeshJobs: number;
    activeCloudSessions: number;
    clusterLoadRatio: number;
  };
  runningTaskJobs: number;
  nodes: FleetNode[];
  containers: CloudContainerRecord[];
  jobs: JobRecord[];
  builds: BuildSessionRecord[];
  config: ClusterConfig;
  cacheStats: CacheStats | null;
  mcpTools: McpToolDescriptor[];
}
