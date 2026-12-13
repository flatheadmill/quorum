//! Supplements not already in the c24 named controller set. This file can
//! also run against c24 as an external driver, without changing that build.
use crate::tape::{Header, NodeSpec, WorldConfig};
use crate::{NodeId, Result, Simulator, Slot, multi_paxos, raft, scenarios};
use serde_json::json;

pub const NAMES: [&str; 12] = [
    "bridge-alignment",
    "bridge-raft-2",
    "bridge-raft-5",
    "bridge-paxos-2",
    "bridge-paxos-5",
    "bridge-raft-zero",
    "bridge-leader-client",
    "bridge-refusal-1",
    "bridge-refusal-3",
    "recover-62-timeout-50",
    "recover-61-timeout-50",
    "recover-62-timeout-51",
];

fn period_cut(name: &str) -> Option<(&'static str, u64)> {
    match name {
        "bridge-raft-2" => Some(("raft", 2)),
        "bridge-raft-5" => Some(("raft", 5)),
        "bridge-paxos-2" => Some(("multi-paxos", 2)),
        "bridge-paxos-5" => Some(("multi-paxos", 5)),
        _ => None,
    }
}

pub fn header(name: &str) -> Result<Header> {
    if let Some((algorithm, period)) = period_cut(name) {
        let mut h = if algorithm == "raft" {
            header("bridge-alignment")?
        } else {
            scenarios::header("calm")?
        };
        h.scenario = name.into();
        h.world.tick_interval = period;
        h.world.jitter = 2;
        return Ok(h);
    }
    if matches!(name, "bridge-raft-zero" | "bridge-leader-client") {
        let mut h = scenarios::header("raft")?;
        h.scenario = name.into();
        h.world.tick_interval = u64::from(name == "bridge-leader-client");
        return Ok(h);
    }
    if matches!(name, "bridge-refusal-1" | "bridge-refusal-3") {
        // Deliberately inconsistent memberships. This is a world refusal
        // control, not a legal quorum or a protocol safety counterexample.
        let nodes = (0..2)
            .map(|id| NodeSpec {
                node: NodeId(id),
                algorithm: "multi-paxos".into(),
                config: json!({"acceptors":[id],"active_proposer":id,
                "contract":"replacement-without-borrowed-memory/1","from_slot":0,
                "initial_round":1,"initial_state":"empty","learners":[id],"proposers":[id]}),
            })
            .collect();
        let mut h = Header::new(
            name,
            7,
            WorldConfig {
                base_latency: 1,
                jitter: 0,
                tick_interval: if name == "bridge-refusal-1" { 1 } else { 3 },
                deadlock_threshold: 1_000_000,
            },
            nodes,
            vec![NodeId(0), NodeId(1)],
        );
        h.schema = 2;
        return Ok(h);
    }
    let (interval, timeouts) = match name {
        "bridge-alignment" => (3, [2, 100, 100]),
        "recover-62-timeout-50" | "recover-61-timeout-50" => (1, [10, 30, 50]),
        "recover-62-timeout-51" => (1, [10, 30, 51]),
        _ => return Err("unknown bridge supplement".into()),
    };
    let mut h = Header::new(
        name,
        7,
        WorldConfig {
            base_latency: 2,
            jitter: 0,
            tick_interval: interval,
            deadlock_threshold: 5000,
        },
        timeouts
            .into_iter()
            .enumerate()
            .map(|(id, timeout)| NodeSpec {
                node: NodeId(id as i32),
                algorithm: "raft".into(),
                config: json!({"count":3,"election_timeout":timeout}),
            })
            .collect(),
        vec![NodeId(0), NodeId(1), NodeId(2)],
    );
    h.schema = 2;
    Ok(h)
}

fn advance(sim: &mut Simulator, tick: u64) -> Result<()> {
    if !sim.run(tick)? {
        return Err(format!("bridge stopped before {tick}"));
    }
    Ok(())
}

pub fn play(name: &str, mut sim: Simulator) -> Result<Simulator> {
    sim.spawn_all()?;
    let owner = NodeId(0);
    if let Some((algorithm, period)) = period_cut(name) {
        // No pending messages or intervening constructions. Node 0 has
        // the first Tick of the boundary on both hosts. Cut after the two
        // election Saves, or after reservation and the first Prepare.
        let at = if algorithm == "raft" {
            2 * period
        } else {
            period
        };
        advance(&mut sim, at - 1)?;
        sim.arm_crash(owner, sim.next_input_id(), 2)?;
        advance(&mut sim, at + 1)?;
        sim.recover(owner)?;
        if algorithm == "multi-paxos" {
            sim.client_message(owner, multi_paxos::propose(json!("successor")))?;
        }
        advance(&mut sim, at + 2 * period + 12)?;
    } else if name == "bridge-raft-zero" {
        advance(&mut sim, 4)?;
        sim.crash(owner)?;
        sim.recover(owner)?;
        advance(&mut sim, 40)?;
    } else if name == "bridge-leader-client" {
        advance(&mut sim, 25)?;
        sim.arm_crash(owner, sim.next_input_id(), 1)?;
        sim.client_message(owner, raft::propose(json!("client-cut")))?;
        sim.recover(owner)?;
        advance(&mut sim, 28)?;
    } else if matches!(name, "bridge-refusal-1" | "bridge-refusal-3") {
        sim.client_message(owner, multi_paxos::propose(json!("a")))?;
        sim.client_message(NodeId(1), multi_paxos::propose(json!("b")))?;
        if sim.run(40).is_ok() || sim.check_projection()?.stopped.as_deref() != Some("split_brain")
        {
            return Err("expected a conflicting second slot claim".into());
        }
        sim.finalize("refused")?;
        return Ok(sim);
    } else if name == "bridge-alignment" {
        advance(&mut sim, 3)?;
        sim.crash(NodeId(1))?;
        sim.client_message(NodeId(1), raft::propose(json!("dropped")))?;
        advance(&mut sim, 4)?;
        sim.recover(NodeId(1))?; // off boundary: next Tick is 6, not 7
        advance(&mut sim, 8)?;
        sim.crash(NodeId(2))?;
        advance(&mut sim, 9)?;
        sim.recover(NodeId(2))?; // on boundary: next Tick is 12, not 9
        advance(&mut sim, 15)?;
    } else {
        let recover = if name == "recover-61-timeout-50" {
            61
        } else {
            62
        };
        sim.crash(NodeId(0))?;
        advance(&mut sim, 40)?;
        sim.client_message(NodeId(1), raft::propose(json!("x")))?;
        advance(&mut sim, 50)?;
        if [1, 2]
            .iter()
            .any(|&id| sim.chosen()[&NodeId(id)].get(&Slot(0)) != Some(&json!("x")))
        {
            return Err("counterexample setup did not teach x".into());
        }
        sim.crash(NodeId(1))?;
        advance(&mut sim, recover)?;
        if sim.pending().iter().any(|e| e.from == NodeId(1)) {
            return Err("counterexample traffic did not drain".into());
        }
        sim.recover(NodeId(0))?;
        advance(&mut sim, recover + 600)?;
    }
    sim.finalize("horizon")?;
    Ok(sim)
}
