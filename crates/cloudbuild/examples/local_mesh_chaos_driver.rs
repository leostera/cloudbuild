//! Full-Chaos Rust DST Harness directly driving production
//! `cloudbuild::local_mesh::select_direct_peer_with_inflight` under:
//!   - Split-brain LAN partitions (LAN probe `direct` independent of Hub `online`)
//!   - Delayed/stale telemetry heartbeats (real load/jobs ahead of reported telemetry)
//!   - Burst dispatches + local in-flight reservations + mid-burst TTL expiry
//!   - Asymmetric overload (overloaded LAN peer vs healthy Hub-only peer -> yields to Hub!)
//!   - Dynamic capability probes (always yields to Hub!)
//!   - Self-node exclusion (`self_mac` present in fleet & direct, must NEVER be chosen)

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{self, BufRead, Write};

use cloudbuild::local_mesh::{DirectPeerProbe, select_direct_peer_with_inflight};
use cloudbuild_protocol::{
    ArchKind, CapabilityProbe, CapabilityTag, NodeCapabilities, NodeId, NodeSummary, NodeTelemetry,
    OsKind, PROTOCOL_VERSION, RouteConstraints,
};
use serde::Deserialize;
use serde_json::{Value, json};

const NODES: [&str; 2] = ["mac_01", "mac_02"];
const SELF_ID: &str = "self_mac";
const CORES: u32 = 8;
const MAX_SLOTS: u32 = 2;

fn make_summary(
    id: &str,
    online: bool,
    cpu_cores: u32,
    max_concurrency: u32,
    active_jobs: u32,
    load_avg_1m: f32,
) -> NodeSummary {
    let node_id = NodeId::parse(id).unwrap();
    NodeSummary {
        node_id: node_id.clone(),
        online,
        capabilities: NodeCapabilities {
            node_id,
            hostname: id.to_owned(),
            os: OsKind::Macos,
            arch: ArchKind::Aarch64,
            cpu_cores,
            total_memory_mb: 65_536,
            gpus: vec![],
            toolchains: vec!["cargo".to_owned()],
            tags: [CapabilityTag::parse("rust").unwrap()]
                .into_iter()
                .collect::<BTreeSet<_>>(),
            properties: Default::default(),
            max_concurrency,
            protocol_version: PROTOCOL_VERSION,
            committed_cores: None,
            committed_memory_mb: None,
            min_free_ram_mb: None,
            max_load_ratio: None,
            low_priority: false,
            storage: None,
            relay: None,
        },
        telemetry: Some(NodeTelemetry {
            active_jobs,
            load_avg_1m,
            free_memory_mb: 32_768,
            disk_free_gb: 200,
            warm_workspaces: vec![],
            uptime_secs: 100,
        }),
        connected_at: None,
        last_seen_at: String::new(),
        total_jobs: 0,
    }
}

#[derive(Clone)]
struct PeerChaos {
    online: bool,
    direct: bool,
    true_load: u32,
    reported_load: u32,
    reported_jobs: u32,
    local_inflight: u32,
}

impl PeerChaos {
    fn new() -> Self {
        Self {
            online: true,
            direct: true,
            true_load: 0,
            reported_load: 0,
            reported_jobs: 0,
            local_inflight: 0,
        }
    }
}

struct Harness {
    peers: BTreeMap<String, PeerChaos>,
    last_decision: Value,
    violated_offline: bool,
    violated_non_direct: bool,
    violated_probe_bypass: bool,
    violated_overload_preference: bool,
    violated_slot_cap: bool,
}

impl Harness {
    fn new() -> Self {
        let mut peers = BTreeMap::new();
        for id in NODES {
            peers.insert(id.to_owned(), PeerChaos::new());
        }
        Self {
            peers,
            last_decision: json!("Init"),
            violated_offline: false,
            violated_non_direct: false,
            violated_probe_bypass: false,
            violated_overload_preference: false,
            violated_slot_cap: false,
        }
    }

    fn build_inputs(
        &self,
    ) -> (
        Vec<NodeSummary>,
        BTreeMap<String, DirectPeerProbe>,
        HashMap<String, u32>,
    ) {
        let mut summaries = Vec::new();
        let mut probes = BTreeMap::new();
        let mut inflight = HashMap::new();

        // Always include an idle, direct `self_mac` node in the snapshot to adversarially verify
        // `select_direct_peer_with_inflight` NEVER self-routes!
        summaries.push(make_summary(SELF_ID, true, 32, 16, 0, 0.0));
        probes.insert(
            SELF_ID.to_owned(),
            DirectPeerProbe {
                base_url: "http://127.0.0.1:9876".to_owned(),
                latency_ms: 1,
                direct: true,
                storage: true,
                relay: true,
            },
        );

        for (idx, id) in NODES.iter().enumerate() {
            let p = &self.peers[*id];
            summaries.push(make_summary(
                id,
                p.online,
                CORES,
                MAX_SLOTS,
                p.reported_jobs,
                p.reported_load as f32,
            ));
            probes.insert(
                (*id).to_owned(),
                DirectPeerProbe {
                    base_url: format!("http://10.0.0.{}:9876", 10 + idx),
                    latency_ms: 12 + idx as u64,
                    direct: p.direct,
                    storage: true,
                    relay: true,
                },
            );
            if p.local_inflight > 0 {
                inflight.insert((*id).to_owned(), p.local_inflight);
            }
        }
        (summaries, probes, inflight)
    }

    fn serialize(&self) -> Value {
        json!({
            "online": NODES.iter().map(|id| json!([id, self.peers[*id].online])).collect::<Vec<_>>(),
            "direct": NODES.iter().map(|id| json!([id, self.peers[*id].direct])).collect::<Vec<_>>(),
            "true_load": NODES.iter().map(|id| json!([id, self.peers[*id].true_load])).collect::<Vec<_>>(),
            "reported_load": NODES.iter().map(|id| json!([id, self.peers[*id].reported_load])).collect::<Vec<_>>(),
            "reported_jobs": NODES.iter().map(|id| json!([id, self.peers[*id].reported_jobs])).collect::<Vec<_>>(),
            "local_inflight": NODES.iter().map(|id| json!([id, self.peers[*id].local_inflight])).collect::<Vec<_>>(),
            "last_decision": self.last_decision,
            "violated_offline": self.violated_offline,
            "violated_non_direct": self.violated_non_direct,
            "violated_probe_bypass": self.violated_probe_bypass,
            "violated_overload_preference": self.violated_overload_preference,
            "violated_slot_cap": self.violated_slot_cap,
        })
    }

    fn step(&mut self, action: &str, args: &[Value]) -> &'static str {
        let short = action.rsplit("::").next().unwrap_or(action);
        match short {
            "lan_partition" => {
                let Some(id) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let Some(p) = self.peers.get_mut(id) else {
                    return "refused";
                };
                if !p.direct {
                    return "refused";
                }
                p.direct = false;
                "took"
            }
            "lan_heal" => {
                let Some(id) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let Some(p) = self.peers.get_mut(id) else {
                    return "refused";
                };
                if p.direct {
                    return "refused";
                }
                p.direct = true;
                "took"
            }
            "hub_disconnect" => {
                let Some(id) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let Some(p) = self.peers.get_mut(id) else {
                    return "refused";
                };
                if !p.online {
                    return "refused";
                }
                p.online = false;
                p.reported_jobs = 0;
                "took"
            }
            "hub_reconnect" => {
                let Some(id) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let Some(p) = self.peers.get_mut(id) else {
                    return "refused";
                };
                if p.online {
                    return "refused";
                }
                p.online = true;
                "took"
            }
            "change_true_load" => {
                let Some(id) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let Some(q) = args.get(1).and_then(Value::as_u64) else {
                    return "refused";
                };
                let Some(p) = self.peers.get_mut(id) else {
                    return "refused";
                };
                if p.true_load == q as u32 {
                    return "refused";
                }
                p.true_load = q as u32;
                "took"
            }
            "deliver_heartbeat" => {
                let Some(id) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let Some(p) = self.peers.get_mut(id) else {
                    return "refused";
                };
                if !p.online || (p.reported_load == p.true_load && p.reported_jobs == 0) {
                    return "refused";
                }
                p.reported_load = p.true_load;
                p.reported_jobs = p.reported_jobs.saturating_sub(1);
                "took"
            }
            "expire_inflight" => {
                let Some(id) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let Some(p) = self.peers.get_mut(id) else {
                    return "refused";
                };
                if p.local_inflight == 0 {
                    return "refused";
                }
                p.local_inflight -= 1;
                if p.online && p.reported_jobs < MAX_SLOTS {
                    p.reported_jobs += 1;
                }
                "took"
            }
            "dispatch_burst" => {
                let (summaries, probes, inflight) = self.build_inputs();
                let constraints = RouteConstraints {
                    os: Some(OsKind::Macos),
                    ..Default::default()
                };
                let any_healthy_peer = self.peers.values().any(|p| {
                    p.online
                        && (p.reported_jobs + p.local_inflight) < MAX_SLOTS
                        && (p.reported_load + p.local_inflight) <= 10
                });
                let hit = select_direct_peer_with_inflight(
                    &summaries,
                    &probes,
                    &constraints,
                    None,
                    Some(SELF_ID),
                    &inflight,
                );
                match hit {
                    Some(h) => {
                        if h.node_id == SELF_ID {
                            self.violated_offline = true;
                            self.last_decision = json!("YieldToHub");
                            return "took";
                        }
                        let p = self.peers.get_mut(&h.node_id).unwrap();
                        if !p.online {
                            self.violated_offline = true;
                        }
                        if !p.direct {
                            self.violated_non_direct = true;
                        }
                        if p.reported_jobs + p.local_inflight >= MAX_SLOTS {
                            self.violated_slot_cap = true;
                        }
                        let chose_overloaded = (p.reported_load + p.local_inflight) > 10;
                        if chose_overloaded && any_healthy_peer {
                            self.violated_overload_preference = true;
                        }
                        p.local_inflight += 1;
                        self.last_decision = json!({ "Direct": h.node_id });
                    }
                    None => {
                        self.last_decision = json!("YieldToHub");
                    }
                }
                "took"
            }
            "dispatch_probed" => {
                let (summaries, probes, inflight) = self.build_inputs();
                let constraints = RouteConstraints {
                    os: Some(OsKind::Macos),
                    probes: vec![CapabilityProbe::parse_cli_spec("spock").unwrap()],
                    ..Default::default()
                };
                let hit = select_direct_peer_with_inflight(
                    &summaries,
                    &probes,
                    &constraints,
                    None,
                    Some(SELF_ID),
                    &inflight,
                );
                if hit.is_some() {
                    self.violated_probe_bypass = true;
                }
                self.last_decision = json!("YieldToHub");
                "took"
            }
            _ => "refused",
        }
    }
}

#[derive(Deserialize)]
struct Command {
    op: String,
    #[serde(default)]
    action: String,
    #[serde(default)]
    args: Vec<Value>,
}

fn main() {
    let stdin = io::stdin();
    let mut stdout = io::stdout().lock();
    let mut harness = Harness::new();

    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(cmd) = serde_json::from_str::<Command>(trimmed) else {
            continue;
        };
        match cmd.op.as_str() {
            "quit" => break,
            "reset" => {
                harness = Harness::new();
                let resp = json!({ "state": harness.serialize() });
                writeln!(stdout, "{resp}").unwrap();
                stdout.flush().unwrap();
            }
            "step" => {
                let outcome = harness.step(&cmd.action, &cmd.args);
                let resp = json!({
                    "outcome": outcome,
                    "state": harness.serialize(),
                });
                writeln!(stdout, "{resp}").unwrap();
                stdout.flush().unwrap();
            }
            _ => {}
        }
    }
}
