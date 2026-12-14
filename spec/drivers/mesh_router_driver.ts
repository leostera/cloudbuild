// Real `spock test` (`mode = drive`) DST harness driving the actual production
// `workers/cloudbuild-worker/src/mesh-router.ts` (`routeBuild` / `isNodeOverloaded`).

import {
  isNodeOverloaded,
  routeBuild,
  type LiveNodeView,
  type RouteConstraints,
} from "../../workers/cloudbuild-worker/src/mesh-router.ts";

const NODES = ["mac_01", "mac_02"] as const;
type NodeId = (typeof NODES)[number];

const CORES = 8;
const MAX_SLOTS = 2;
const TOTAL_RAM_MB = 16_384;
const WORKSPACE_ID = "ws-dst";

interface NodeState {
  online: boolean;
  load_e: number;
  active_jobs: number;
  high_mem: boolean;
  warm: boolean;
}

interface HarnessState {
  nodes: Record<NodeId, NodeState>;
  last_choice: "NoRoute" | { Routed: NodeId };
  picked_overloaded_over_healthy: boolean;
}

const CONSTRAINTS: RouteConstraints = {
  os: "macos",
  arch: "aarch64",
  require_tags: [],
  fallback: "none",
};

function makeInitial(): HarnessState {
  return {
    nodes: {
      mac_01: { online: true, load_e: 0, active_jobs: 0, high_mem: true, warm: false },
      mac_02: { online: true, load_e: 0, active_jobs: 0, high_mem: true, warm: false },
    },
    last_choice: "NoRoute",
    picked_overloaded_over_healthy: false,
  };
}

function toLiveViews(st: HarnessState, nowMs: number): LiveNodeView[] {
  return NODES.map((id) => {
    const n = st.nodes[id];
    return {
      node_id: id,
      online: n.online,
      last_seen_ms: nowMs,
      capabilities: {
        os: "macos",
        arch: "aarch64",
        cpu_cores: CORES,
        total_memory_mb: TOTAL_RAM_MB,
        gpus: [],
        toolchains: ["rust"],
        tags: [],
        properties: {},
        max_concurrency: MAX_SLOTS,
      },
      telemetry: {
        active_jobs: n.active_jobs,
        load_avg_1m: n.load_e,
        free_memory_mb: n.high_mem ? TOTAL_RAM_MB : 0,
        free_disk_mb: 100_000,
        warm_workspaces: n.warm ? [WORKSPACE_ID] : [],
      },
    };
  });
}

function serializeState(st: HarnessState) {
  return {
    online: NODES.map((id) => [id, st.nodes[id].online]),
    load_e: NODES.map((id) => [id, st.nodes[id].load_e]),
    active_jobs: NODES.map((id) => [id, st.nodes[id].active_jobs]),
    high_mem: NODES.map((id) => [id, st.nodes[id].high_mem]),
    warm: NODES.map((id) => [id, st.nodes[id].warm]),
    last_choice: st.last_choice,
    picked_overloaded_over_healthy: st.picked_overloaded_over_healthy,
  };
}

let state = makeInitial();
const NOW_MS = 1_700_000_000_000;

function shortAction(name: string): string {
  const idx = name.lastIndexOf("::");
  return idx >= 0 ? name.slice(idx + 2) : name;
}

function handleStep(actionName: string, args: unknown[]): { outcome: "took" | "refused"; state: unknown } {
  const act = shortAction(actionName);

  if (act === "set_load") {
    const id = args[0] as NodeId;
    const q = args[1] as number;
    const n = state.nodes[id];
    if (!n || !n.online || q === n.load_e) {
      return { outcome: "refused", state: serializeState(state) };
    }
    n.load_e = q;
    return { outcome: "took", state: serializeState(state) };
  }

  if (act === "toggle_mem") {
    const id = args[0] as NodeId;
    const n = state.nodes[id];
    if (!n || !n.online) {
      return { outcome: "refused", state: serializeState(state) };
    }
    n.high_mem = !n.high_mem;
    return { outcome: "took", state: serializeState(state) };
  }

  if (act === "toggle_warm") {
    const id = args[0] as NodeId;
    const n = state.nodes[id];
    if (!n || !n.online) {
      return { outcome: "refused", state: serializeState(state) };
    }
    n.warm = !n.warm;
    return { outcome: "took", state: serializeState(state) };
  }

  if (act === "go_offline") {
    const id = args[0] as NodeId;
    const n = state.nodes[id];
    if (!n || !n.online) {
      return { outcome: "refused", state: serializeState(state) };
    }
    n.online = false;
    n.active_jobs = 0;
    n.load_e = 0;
    return { outcome: "took", state: serializeState(state) };
  }

  if (act === "go_online") {
    const id = args[0] as NodeId;
    const n = state.nodes[id];
    if (!n || n.online) {
      return { outcome: "refused", state: serializeState(state) };
    }
    n.online = true;
    return { outcome: "took", state: serializeState(state) };
  }

  if (act === "dispatch") {
    const views = toLiveViews(state, NOW_MS);
    const hasHealthy = views.some(
      (v) => v.online && (v.telemetry?.active_jobs ?? 0) < MAX_SLOTS && !isNodeOverloaded(v),
    );
    const decision = routeBuild(CONSTRAINTS, WORKSPACE_ID, views, NOW_MS);
    if (decision.kind !== "agent") {
      return { outcome: "refused", state: serializeState(state) };
    }
    const chosenId = decision.node_id as NodeId;
    const chosenView = views.find((v) => v.node_id === chosenId)!;
    const violated = isNodeOverloaded(chosenView) && hasHealthy;
    state.nodes[chosenId].active_jobs += 1;
    state.last_choice = { Routed: chosenId };
    if (violated) {
      state.picked_overloaded_over_healthy = true;
    }
    return { outcome: "took", state: serializeState(state) };
  }

  if (act === "reject_full") {
    const views = toLiveViews(state, NOW_MS);
    const decision = routeBuild(CONSTRAINTS, WORKSPACE_ID, views, NOW_MS);
    if (decision.kind === "agent") {
      return { outcome: "refused", state: serializeState(state) };
    }
    state.last_choice = "NoRoute";
    return { outcome: "took", state: serializeState(state) };
  }

  if (act === "finish") {
    const id = args[0] as NodeId;
    const n = state.nodes[id];
    if (!n || !n.online || n.active_jobs <= 0) {
      return { outcome: "refused", state: serializeState(state) };
    }
    n.active_jobs -= 1;
    return { outcome: "took", state: serializeState(state) };
  }

  return { outcome: "refused", state: serializeState(state) };
}

const decoder = new TextDecoder();
let buffer = "";

for await (const chunk of Bun.stdin.stream()) {
  buffer += decoder.decode(chunk, { stream: true });
  let nl = buffer.indexOf("\n");
  while (nl >= 0) {
    const line = buffer.slice(0, nl).trim();
    buffer = buffer.slice(nl + 1);
    nl = buffer.indexOf("\n");
    if (!line) continue;

    const msg = JSON.parse(line) as {
      op: "reset" | "step" | "quit";
      action?: string;
      args?: unknown[];
    };

    if (msg.op === "quit") {
      process.exit(0);
    } else if (msg.op === "reset") {
      state = makeInitial();
      console.log(JSON.stringify({ state: serializeState(state) }));
    } else if (msg.op === "step") {
      const res = handleStep(msg.action ?? "", msg.args ?? []);
      console.log(JSON.stringify(res));
    }
  }
}
