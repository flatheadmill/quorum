//! Native scenario configuration and factories, outside the record-ignorant world.
use crate::tape::{Header, NodeSpec, WorldConfig};
use crate::{
    Node, NodeId, Result, Simulator,
    multi_paxos::{self, MultiPaxosNode},
    ping_pong::PingPongNode,
    raft::{RaftNode, propose},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::io::Write;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RaftConfig {
    count: i32,
    election_timeout: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PingConfig {
    count: i32,
}
pub fn names() -> impl Iterator<Item = &'static str> {
    [
        "raft",
        "ping-pong",
        "calm",
        "duel-inclusion",
        "duel-exclusion",
        "wake-custody",
        "wake-cuts",
    ]
    .into_iter()
    .chain(crate::tickets::exhibit::NAMES)
    .chain(crate::progress::NAMES)
    .chain(crate::raft_time::names())
    .chain(crate::paxos_time::cases::names())
    .chain(crate::replacement_raft::SCENARIOS.iter().copied())
    .chain(crate::replacement_paxos::SCENARIOS.iter().copied())
}
pub fn factory(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn Node>> {
    match spec.algorithm.as_str() {
        "raft" => {
            let c: RaftConfig =
                serde_json::from_value(spec.config.clone()).map_err(|e| e.to_string())?;
            Ok(Box::new(RaftNode::restore(
                spec.node,
                c.count,
                c.election_timeout,
                records,
            )?))
        }
        "ping-pong" => {
            if !records.is_empty() {
                return Err("Ping/Pong has no durable record vocabulary".into());
            }
            let c: PingConfig =
                serde_json::from_value(spec.config.clone()).map_err(|e| e.to_string())?;
            if c.count <= 0 || spec.node.0 < 0 || spec.node.0 >= c.count {
                return Err("invalid Ping/Pong node configuration".into());
            }
            Ok(Box::new(PingPongNode::new(spec.node, c.count)))
        }
        "multi-paxos" => {
            let config: multi_paxos::Config =
                serde_json::from_value(spec.config.clone()).map_err(|e| e.to_string())?;
            Ok(Box::new(MultiPaxosNode::restore(
                spec.node, config, records,
            )?))
        }
        other => Err(format!("no factory for algorithm {other}")),
    }
}
pub fn timed_factory(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn crate::time::Node>> {
    match spec.algorithm.as_str() {
        crate::tickets::DESK => crate::tickets::open(spec, records),
        crate::tickets::CUSTOMER => crate::tickets::customer(spec, records),
        crate::tickets::OFFICE => crate::tickets::office(spec, records),
        "wake-custody" => crate::wake::construct(spec, records),
        "legacy-tick" => crate::bridge::construct(spec, records),
        crate::paxos_time::cases::ALGORITHM => crate::paxos_time::cases::construct(spec, records),
        crate::raft_time::cases::ALGORITHM => crate::raft_time::construct(spec, records),
        "judgment-raft" => crate::progress::construct(spec, records),
        other => Err(format!("no timed factory for algorithm {other}")),
    }
}
pub fn header(scenario: &str) -> Result<Header> {
    if crate::tickets::exhibit::NAMES.contains(&scenario) {
        return crate::tickets::exhibit::header(scenario);
    }
    if scenario.starts_with("P.") {
        return crate::paxos_time::cases::header(scenario);
    }
    if scenario.starts_with("R.") {
        return crate::raft_time::header(scenario);
    }
    if crate::progress::NAMES.contains(&scenario) {
        return crate::progress::header(scenario);
    }
    if matches!(scenario, "wake-custody" | "wake-cuts") {
        return Ok(crate::wake::header(scenario));
    }
    if crate::replacement_raft::SCENARIOS.contains(&scenario) {
        return crate::replacement_raft::header(scenario);
    }
    if crate::replacement_paxos::SCENARIOS.contains(&scenario) {
        return crate::replacement_paxos::header(scenario);
    }
    let (world, nodes, acceptors) = match scenario {
        "raft" => (
            WorldConfig {
                base_latency: 1,
                jitter: 0,
                tick_interval: 1,
                deadlock_threshold: 200,
            },
            (0..2)
                .map(|id| NodeSpec {
                    node: NodeId(id),
                    algorithm: "raft".into(),
                    config: json!({"count":2,"election_timeout":15+id*2}),
                })
                .collect(),
            vec![NodeId(0), NodeId(1)],
        ),
        "ping-pong" => (
            WorldConfig {
                base_latency: 10,
                jitter: 5,
                tick_interval: 1,
                deadlock_threshold: 1000,
            },
            (0..2)
                .map(|id| NodeSpec {
                    node: NodeId(id),
                    algorithm: "ping-pong".into(),
                    config: json!({"count":2}),
                })
                .collect(),
            vec![],
        ),
        "calm" => {
            let membership = vec![NodeId(0), NodeId(1), NodeId(2)];
            let config = json!({
                "contract": "replacement-without-borrowed-memory/1",
                "acceptors": membership,
                "learners": membership,
                "proposers": membership,
                "active_proposer": 0,
                "from_slot": 0,
                "initial_round": 1,
                "initial_state": "empty",
            });
            let nodes = membership
                .iter()
                .map(|&node| NodeSpec {
                    node,
                    algorithm: "multi-paxos".into(),
                    config: config.clone(),
                })
                .collect();
            (
                WorldConfig {
                    base_latency: 1,
                    jitter: 0,
                    tick_interval: 1,
                    deadlock_threshold: 200,
                },
                nodes,
                membership,
            )
        }
        "duel-inclusion" | "duel-exclusion" => {
            let membership = vec![NodeId(0), NodeId(1), NodeId(2)];
            let nodes = membership
                .iter()
                .map(|&node| NodeSpec {
                    node,
                    algorithm: "multi-paxos".into(),
                    config: json!({
                        "contract": "replacement-without-borrowed-memory/1",
                        "acceptors": membership,
                        "learners": membership,
                        "proposers": [0, 1],
                        "active_proposer": if node.0 < 2 { Some(node) } else { None },
                        "from_slot": 0,
                        "initial_round": if node == NodeId(1) { 2 } else { 1 },
                        "initial_state": "empty",
                    }),
                })
                .collect();
            (
                WorldConfig {
                    base_latency: 1,
                    jitter: 3,
                    tick_interval: 1,
                    deadlock_threshold: 200,
                },
                nodes,
                membership,
            )
        }
        _ => {
            return Err(format!(
                "unknown scenario {scenario:?}; run quorum scenarios for names"
            ));
        }
    };
    let seed = match scenario {
        "duel-inclusion" => 331,
        "duel-exclusion" => 1271,
        _ => 42,
    };
    let mut header = Header::new(scenario, seed, world, nodes, acceptors);
    header.schema = 2;
    Ok(header)
}
pub fn capture(scenario: &str, output: Box<dyn Write>) -> Result<Simulator> {
    if crate::tickets::exhibit::NAMES.contains(&scenario) {
        return crate::tickets::exhibit::capture(scenario, output);
    }
    if scenario.starts_with("P.") {
        return crate::paxos_time::cases::capture(scenario, output);
    }
    if scenario.starts_with("R.") {
        return crate::raft_time::capture(scenario, output);
    }
    if crate::progress::NAMES.contains(&scenario) {
        return crate::progress::capture(scenario, output);
    }
    if matches!(scenario, "wake-custody" | "wake-cuts") {
        return crate::wake::capture(scenario, output);
    }
    play(
        scenario,
        Simulator::new(header(scenario)?, output, factory)?,
    )
}

// The bridge runs the very same external controls, not a translation of
// observations (or answers) from the other host's tape.
pub(crate) fn play(scenario: &str, mut sim: Simulator) -> Result<Simulator> {
    if crate::replacement_raft::SCENARIOS.contains(&scenario) {
        return crate::replacement_raft::play(scenario, sim);
    }
    if crate::replacement_paxos::SCENARIOS.contains(&scenario) {
        return crate::replacement_paxos::play(scenario, sim);
    }
    sim.spawn_all()?;
    if scenario == "calm" {
        for value in ["alpha", "beta", "gamma"] {
            sim.client_message(NodeId(0), multi_paxos::propose(json!(value)))?;
        }
        let progressed = sim.run(8)?;
        sim.finalize(if progressed { "horizon" } else { "no_progress" })?;
        return Ok(sim);
    }
    if matches!(scenario, "duel-inclusion" | "duel-exclusion") {
        sim.client_message(NodeId(0), multi_paxos::propose(json!("x")))?;
        sim.client_message(NodeId(1), multi_paxos::propose(json!("y")))?;
        if !sim.run(28)? {
            return Err("Duel stopped before its declared horizon".into());
        }
        let account = sim.check_projection()?.account();
        if account.active_input.is_some()
            || !account.unreached_desires.is_empty()
            || !account.open_attempts.is_empty()
            || !account.queued.is_empty()
            || !account.arrived.is_empty()
            || !account.clients.is_empty()
            || !account.due_messages.is_empty()
            || !account.due_ticks.is_empty()
            || account.no_progress_due.is_some()
        {
            return Err("Duel horizon reached with unfinished world work".into());
        }
        sim.finalize("horizon")?;
        return Ok(sim);
    }
    if scenario == "raft" {
        if !sim.run(25)? {
            sim.finalize("no_progress")?;
            return Ok(sim);
        }
        sim.client_message(NodeId(0), propose(json!("alpha")))?;
    }
    let progressed = sim.run(40)?;
    sim.finalize(if progressed { "horizon" } else { "no_progress" })?;
    Ok(sim)
}
