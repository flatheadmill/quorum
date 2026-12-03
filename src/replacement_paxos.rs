//! Native Multi-Paxos replacement histories; the world supplies only local saves.
use crate::multi_paxos::{Config, Contract, InitialState, propose};
use crate::scenarios::factory;
use crate::tape::{Header, NodeSpec, WorldConfig};
use crate::{InputId, NodeId, Result, Simulator, Slot};
use std::io::Write;

pub const SCENARIOS: &[&str] = &[
    "paxos-promise-cut-0",
    "paxos-promise-cut-1",
    "paxos-promise-cut-2",
    "paxos-accept-cut-0",
    "paxos-accept-cut-1",
    "paxos-accept-cut-2",
    "paxos-accept-cut-3",
    "paxos-reservation-cut-0",
    "paxos-reservation-cut-1",
    "paxos-reservation-cut-2",
    "paxos-reservation-cut-3",
    "paxos-reservation-cut-4",
    "paxos-volatile-ready",
    "paxos-volatile-waiting",
    "paxos-old-envelope",
    "paxos-relearning",
    "paxos-repeated-replacement",
    "paxos-first-tick",
    "paxos-client-only",
    "paxos-initial-max",
    "paxos-unfulfilled-max",
    "paxos-burned-max",
    "paxos-remote-max",
    "paxos-cut-sweep",
];

/// Inventory consists only of closed baseline answers and their actual results.
pub const SWEEP_BASELINE_HORIZON: u64 = 4;
/// Absolute horizon, with recovery only at the next completed step boundary.
pub const SWEEP_CONTINUATION_HORIZON: u64 = 6;

fn cut(name: &str, prefix: &str) -> Option<usize> {
    name.strip_prefix(prefix)?.parse().ok()
}

pub fn header(name: &str) -> Result<Header> {
    if !SCENARIOS.contains(&name) {
        return Err(format!("unknown Multi-Paxos replacement scenario {name}"));
    }
    let (ids, acceptors, learners, proposers): (Vec<i32>, Vec<i32>, Vec<i32>, Vec<i32>) =
        if name == "paxos-cut-sweep" {
            (vec![0, 1], vec![0, 1], vec![0], vec![0])
        } else if name == "paxos-remote-max" {
            (vec![0, 1, 2, 3], vec![0, 1, 2], vec![0], vec![0, 3])
        } else if name == "paxos-burned-max" {
            (
                (0..6).collect(),
                vec![0, 1, 2],
                vec![0, 1, 2, 3],
                vec![0, 4, 5],
            )
        } else {
            (
                (0..6).collect(),
                vec![1, 2, 3],
                vec![0, 1, 2, 3],
                vec![0, 4, 5],
            )
        };
    let nodes = ids
        .into_iter()
        .map(|id| {
            let round = if (id == 0
                && matches!(
                    name,
                    "paxos-initial-max" | "paxos-unfulfilled-max" | "paxos-burned-max"
                ))
                || (id == 3 && name == "paxos-remote-max")
            {
                u64::MAX
            } else if id == 4 {
                1
            } else if id == 5 {
                3
            } else {
                2
            };
            let config = Config {
                contract: Contract::Replacement,
                acceptors: acceptors.iter().copied().map(NodeId).collect(),
                learners: learners.iter().copied().map(NodeId).collect(),
                proposers: proposers.iter().copied().map(NodeId).collect(),
                active_proposer: Some(if proposers.contains(&id) {
                    NodeId(id)
                } else {
                    NodeId(0)
                }),
                from_slot: Slot(0),
                initial_round: round,
                initial_state: InitialState::Empty,
            };
            Ok(NodeSpec {
                node: NodeId(id),
                algorithm: "multi-paxos".into(),
                config: serde_json::to_value(config).map_err(|error| error.to_string())?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut header = Header::new(
        name,
        73,
        WorldConfig {
            base_latency: 1,
            jitter: 0,
            tick_interval: u64::from(name != "paxos-client-only"),
            deadlock_threshold: 100,
        },
        nodes,
        acceptors.into_iter().map(NodeId).collect(),
    );
    header.schema = 2;
    Ok(header)
}

fn world(name: &str, output: Box<dyn Write>) -> Result<Simulator> {
    let mut sim = Simulator::new(header(name)?, output, factory)?;
    sim.spawn_all()?;
    // Auxiliary native proposers wake only for the explicitly named probes.
    if name != "paxos-cut-sweep" && name != "paxos-remote-max" {
        sim.crash(NodeId(4))?;
        sim.crash(NodeId(5))?;
    }
    Ok(sim)
}

fn advance(sim: &mut Simulator, horizon: u64) -> Result<()> {
    if !sim.run(horizon)? {
        return Err(format!(
            "Multi-Paxos replacement stopped before tick {horizon}"
        ));
    }
    Ok(())
}

// All these native runs use unit latency. Freeze the same ready queue as step(),
// counting only inputs that will actually dispatch, never a drop to a corpse.
fn arm_message(sim: &mut Simulator, to: NodeId, kind: &str, completed: usize) -> Result<()> {
    let next = sim.tick() + 1;
    let partitions = sim.effective_partitions();
    let mut offset = 0;
    for envelope in sim.pending() {
        if envelope.deliver_tick > next
            || partitions
                .get(&(envelope.from, envelope.to))
                .is_some_and(|until| *until > next)
            || sim.live_incarnation(envelope.to).is_none()
        {
            continue;
        }
        if envelope.to == to && envelope.payload["type"] == kind {
            return sim.arm_crash(to, InputId(sim.next_input_id().0 + offset), completed);
        }
        offset += 1;
    }
    Err(format!("missing native {kind} probe for {}", to.0))
}

fn durable_cut(sim: &mut Simulator, accepted: bool, completed: usize) -> Result<()> {
    if accepted {
        // The original Prepare is dropped while target 3 is down. The quorum
        // at 1,2 still sends a genuine Accept, returning both saves at target 3.
        sim.crash(NodeId(3))?;
        sim.client_message(NodeId(0), propose(serde_json::json!("alpha")))?;
        advance(sim, 3)?;
        sim.recover(NodeId(3))?;
        arm_message(sim, NodeId(3), "accept", completed)?;
        advance(sim, 4)?;
    } else {
        advance(sim, 1)?;
        arm_message(sim, NodeId(3), "prepare", completed)?;
        advance(sim, 2)?;
    }
    sim.recover(NodeId(3))?;
    // A lower ballot first distinguishes a fulfilled promise from empty state.
    sim.recover(NodeId(4))?;
    let low = sim.tick() + 2;
    advance(sim, low)?;
    // A higher Prepare then exposes the exact accepted suffix, independently
    // of whether the predecessor's Promise/Accepted reply ever escaped.
    sim.recover(NodeId(5))?;
    advance(sim, low + 2)
}

fn reservation_cut(sim: &mut Simulator, completed: usize) -> Result<()> {
    sim.client_message(NodeId(0), propose(serde_json::json!("predecessor-only")))?;
    sim.arm_crash(NodeId(0), sim.next_input_id(), completed)?;
    advance(sim, 1)?;
    sim.recover(NodeId(0))?;
    sim.client_message(NodeId(0), propose(serde_json::json!("successor-only")))?;
    advance(sim, 7)
}

fn volatile_pair(sim: &mut Simulator, waiting: bool) -> Result<()> {
    if waiting {
        for from in 1..=3 {
            sim.partition(NodeId(from), NodeId(0), 100)?;
        }
    }
    advance(sim, 3)?;
    // Ready emits Accept; waiting only queues. Neither action saves at node 0.
    sim.client_message(NodeId(0), propose(serde_json::json!("predecessor-only")))?;
    sim.crash(NodeId(0))?;
    sim.recover(NodeId(0))?;
    sim.client_message(NodeId(0), propose(serde_json::json!("successor-only")))?;
    advance(sim, 4)
}

fn relearning(sim: &mut Simulator) -> Result<()> {
    sim.client_message(NodeId(0), propose(serde_json::json!("alpha")))?;
    advance(sim, 5)?;
    // Commit and self-addressed Chosen have both fulfilled; Chosen is pending.
    sim.crash(NodeId(0))?;
    sim.recover(NodeId(0))?;
    advance(sim, 8)
}

fn repeated(sim: &mut Simulator) -> Result<()> {
    sim.client_message(NodeId(0), propose(serde_json::json!("alpha")))?;
    advance(sim, 5)?;
    sim.crash(NodeId(3))?;
    sim.recover(NodeId(3))?;
    sim.client_message(NodeId(0), propose(serde_json::json!("beta")))?;
    advance(sim, 8)?;
    sim.crash(NodeId(3))?;
    sim.recover(NodeId(3))?;
    sim.recover(NodeId(5))?;
    advance(sim, 10)
}

fn remote_max(output: Box<dyn Write>) -> Result<Simulator> {
    let mut sim = Simulator::new(header("paxos-remote-max")?, output, factory)?;
    for node in [1, 2, 3] {
        sim.spawn(NodeId(node))?;
    }
    advance(&mut sim, 1)?;
    sim.spawn(NodeId(0))?;
    // Remote MAX promise arrives before this incarnation's first Tick.
    advance(&mut sim, 2)?;
    sim.crash(NodeId(0))?;
    sim.recover(NodeId(0))?;
    advance(&mut sim, 5)?;
    sim.finalize("horizon")?;
    Ok(sim)
}

pub fn capture(name: &str, output: Box<dyn Write>) -> Result<Simulator> {
    if name == "paxos-cut-sweep" {
        return sweep_case(None, output);
    }
    if name == "paxos-remote-max" {
        return remote_max(output);
    }
    let mut sim = world(name, output)?;
    if let Some(completed) = cut(name, "paxos-promise-cut-") {
        durable_cut(&mut sim, false, completed)?;
    } else if let Some(completed) = cut(name, "paxos-accept-cut-") {
        durable_cut(&mut sim, true, completed)?;
    } else if let Some(completed) = cut(name, "paxos-reservation-cut-") {
        reservation_cut(&mut sim, completed)?;
    } else {
        match name {
            "paxos-volatile-ready" => volatile_pair(&mut sim, false)?,
            "paxos-volatile-waiting" => volatile_pair(&mut sim, true)?,
            "paxos-old-envelope" | "paxos-relearning" => relearning(&mut sim)?,
            "paxos-repeated-replacement" => repeated(&mut sim)?,
            "paxos-first-tick" | "paxos-initial-max" => {
                sim.client_message(NodeId(0), propose(serde_json::json!("alpha")))?;
                sim.client_message(NodeId(0), propose(serde_json::json!("beta")))?;
                advance(&mut sim, 7)?;
            }
            "paxos-client-only" => {
                sim.client_message(NodeId(0), propose(serde_json::json!("predecessor-only")))?;
                advance(&mut sim, 3)?;
                sim.crash(NodeId(0))?;
                sim.recover(NodeId(0))?;
                sim.client_message(NodeId(0), propose(serde_json::json!("successor-only")))?;
                advance(&mut sim, 6)?;
            }
            "paxos-unfulfilled-max" => reservation_cut(&mut sim, 0)?,
            "paxos-burned-max" => {
                sim.arm_crash(NodeId(0), sim.next_input_id(), 1)?;
                advance(&mut sim, 1)?;
                // Failure is the expected world-witnessed outcome, not a
                // replacement stub. Retrying must not consume an incarnation.
                if sim.recover(NodeId(0)).is_ok() || sim.recover(NodeId(0)).is_ok() {
                    return Err("fulfilled MAX reservation unexpectedly reconstructed".into());
                }
                // Native peer probes the failed identity's acceptor endpoint;
                // it must still be a corpse, not an installed partial service.
                sim.recover(NodeId(5))?;
                advance(&mut sim, 3)?;
            }
            _ => return Err(format!("unknown Multi-Paxos replacement scenario {name}")),
        }
    }
    sim.finalize("horizon")?;
    Ok(sim)
}

pub fn sweep_case(
    cut: Option<(NodeId, InputId, usize)>,
    output: Box<dyn Write>,
) -> Result<Simulator> {
    let mut sim = world("paxos-cut-sweep", output)?;
    if let Some((node, input, completed)) = cut {
        sim.arm_crash(node, input, completed)?;
    }
    sim.client_message(NodeId(0), propose(serde_json::json!("sweep")))?;
    if let Some((node, _, _)) = cut
        && sim.live_incarnation(node).is_none()
    {
        sim.recover(node)?;
    }
    let horizon = if cut.is_some() {
        SWEEP_CONTINUATION_HORIZON
    } else {
        SWEEP_BASELINE_HORIZON
    };
    for tick in 1..=horizon {
        advance(&mut sim, tick)?;
        if let Some((node, _, _)) = cut
            && sim.live_incarnation(node).is_none()
        {
            sim.recover(node)?;
        }
    }
    if sim.crash_arm().is_some() {
        return Err("Paxos sweep missed its baseline input".into());
    }
    sim.finalize("horizon")?;
    Ok(sim)
}
