//! Native Raft replacement histories. Fixed configuration is the only factory input
//! besides the world's fulfilled local saves; all protocol traffic comes from Raft.
use crate::raft::propose;
use crate::scenarios::factory;
use crate::tape::{Header, NodeSpec, WorldConfig};
use crate::{InputId, NodeId, Result, Simulator};
use serde_json::json;
use std::io::Write;

pub const SCENARIOS: &[&str] = &[
    "raft-election-cut-0",
    "raft-election-cut-1",
    "raft-election-cut-2",
    "raft-election-cut-3",
    "raft-election-cut-4",
    "raft-higher-term-cut-0",
    "raft-higher-term-cut-1",
    "raft-higher-term-cut-2",
    "raft-higher-term-cut-3",
    "raft-higher-term-cut-4",
    "raft-log-cut-0",
    "raft-log-cut-1",
    "raft-log-cut-2",
    "raft-log-cut-3",
    "raft-volatile-leader",
    "raft-volatile-candidate",
    "raft-old-envelope",
    "raft-relearning",
    "raft-cut-sweep",
];

/// Enumerate closed answers in this baseline only, never in its crash branches.
pub const SWEEP_BASELINE_HORIZON: u64 = 4;
/// Each selected baseline cut continues to this absolute tick, recovering at the
/// end of the interrupted step (or immediately after a selected client turn).
pub const SWEEP_CONTINUATION_HORIZON: u64 = 6;

fn cut(name: &str, prefix: &str, maximum: usize) -> Option<usize> {
    let value = name.strip_prefix(prefix)?.parse::<usize>().ok()?;
    (value <= maximum).then_some(value)
}

pub fn header(name: &str) -> Result<Header> {
    if !SCENARIOS.contains(&name) {
        return Err(format!("unknown Raft replacement scenario {name}"));
    }
    let timeouts: &[u64] = if name.starts_with("raft-higher-term-cut-") {
        &[2, 3, 4]
    } else if name.starts_with("raft-election-cut-") {
        &[2, 3, 1000]
    } else if name.starts_with("raft-log-cut-") {
        &[2, 5, 1000]
    } else if name.starts_with("raft-volatile-") {
        &[10, 1000, 1000]
    } else if name == "raft-cut-sweep" {
        &[1, 1000]
    } else {
        &[2, 1000, 1000]
    };
    let mut header = Header::new(
        name,
        41,
        WorldConfig {
            base_latency: 1,
            jitter: 0,
            tick_interval: 1,
            deadlock_threshold: 100,
        },
        timeouts
            .iter()
            .enumerate()
            .map(|(node, timeout)| NodeSpec {
                node: NodeId(node as i32),
                algorithm: "raft".into(),
                config: json!({"count":timeouts.len(),"election_timeout":timeout}),
            })
            .collect(),
        (0..timeouts.len())
            .map(|node| NodeId(node as i32))
            .collect(),
    );
    header.schema = 2;
    Ok(header)
}

fn advance(sim: &mut Simulator, horizon: u64) -> Result<()> {
    if !sim.run(horizon)? {
        return Err(format!(
            "Raft replacement history stopped before tick {horizon}"
        ));
    }
    Ok(())
}

fn isolate_sends(sim: &mut Simulator, from: i32, peers: &[i32]) -> Result<()> {
    for &to in peers {
        sim.partition(NodeId(from), NodeId(to), 100)?;
    }
    Ok(())
}

fn election(sim: &mut Simulator, completed: usize) -> Result<()> {
    // Node 0's election answer is term, self-vote, RequestVote(1), RequestVote(2).
    // Its escaped requests stay partitioned, allowing node 1's independent
    // term-1 request to probe the replacement at tick 4.
    isolate_sends(sim, 0, &[1, 2])?;
    isolate_sends(sim, 1, &[2])?;
    advance(sim, 1)?;
    sim.arm_crash(NodeId(0), sim.next_input_id(), completed)?;
    advance(sim, 2)?;
    sim.recover(NodeId(0))?;
    advance(sim, 4)
}

fn higher_term(sim: &mut Simulator, completed: usize) -> Result<()> {
    isolate_sends(sim, 0, &[1, 2])?;
    isolate_sends(sim, 1, &[2])?;
    isolate_sends(sim, 2, &[1])?;
    advance(sim, 2)?;
    // The predecessor has durably voted for itself in term 1. While it is down,
    // node 1's first request is dropped, and node 1 starts its term-2 election.
    sim.crash(NodeId(0))?;
    advance(sim, 6)?;
    sim.recover(NodeId(0))?;
    sim.arm_crash(NodeId(0), sim.next_input_id(), completed)?;
    advance(sim, 7)?;
    sim.recover(NodeId(0))?;
    // Node 2's second election supplies a different candidate in the same term.
    // A term-only prefix must grant it despite the old term-1 self-vote.
    advance(sim, 9)
}

fn conflicting_log(sim: &mut Simulator, completed: usize) -> Result<()> {
    advance(sim, 4)?;
    isolate_sends(sim, 0, &[1, 2])?;
    sim.client_message(NodeId(0), propose(json!("old")))?;
    sim.crash(NodeId(0))?;
    advance(sim, 9)?;
    // Node 1 was elected in term 2 with node 2. Its ordinary leader heartbeat
    // precedes the conflicting append, first saving node 0's higher term.
    sim.client_message(NodeId(1), propose(json!("new")))?;
    sim.recover(NodeId(0))?;
    let target = InputId(sim.next_input_id().0 + 2);
    sim.arm_crash(NodeId(0), target, completed)?;
    advance(sim, 10)?;
    // Keep the follower down until the retry is admitted: its short fixed
    // election timeout must not create an unrelated higher-term campaign.
    advance(sim, 12)?;
    sim.recover(NodeId(0))?;
    // The original term-2 leader retries through its ordinary heartbeat path.
    // Old log => truncate+append; truncated log => append; saved new log => no
    // log saves, even if its first response was never admitted.
    advance(sim, 13)
}

fn volatile_pair(sim: &mut Simulator, candidate: bool) -> Result<()> {
    if candidate {
        isolate_sends(sim, 1, &[0])?;
        isolate_sends(sim, 2, &[0])?;
    }
    advance(sim, 15)?;
    // At tick 15 the leader's Tick emits heartbeats; the candidate's Tick is
    // empty. Neither has appended anything, and both saved term 1/self-vote.
    sim.crash(NodeId(0))?;
    sim.recover(NodeId(0))?;
    // Same kind, sender and payload, before pending old messages can arrive.
    sim.client_message(NodeId(0), propose(json!("after-replacement")))
}

fn old_envelope(sim: &mut Simulator) -> Result<()> {
    advance(sim, 4)?;
    sim.client_message(NodeId(0), propose(json!("old-envelope")))?;
    // The native leader's append is already admitted but not yet delivered.
    sim.crash(NodeId(1))?;
    sim.recover(NodeId(1))?;
    advance(sim, 8)
}

fn relearning(sim: &mut Simulator) -> Result<()> {
    advance(sim, 4)?;
    sim.client_message(NodeId(0), propose(json!("alpha")))?;
    advance(sim, 8)?;
    sim.crash(NodeId(1))?;
    sim.recover(NodeId(1))?;
    // This ordinary replication carries leader_commit=0. It re-learns alpha,
    // adds beta durably, and leaves the original leader alive throughout.
    sim.client_message(NodeId(0), propose(json!("beta")))?;
    advance(sim, 13)?;
    sim.crash(NodeId(1))?;
    sim.recover(NodeId(1))?;
    // An otherwise empty heartbeat now re-learns both durable entries.
    advance(sim, 18)
}

pub fn capture(name: &str, output: Box<dyn Write>) -> Result<Simulator> {
    play(name, Simulator::new(header(name)?, output, factory)?)
}

pub(crate) fn play(name: &str, mut sim: Simulator) -> Result<Simulator> {
    if name == "raft-cut-sweep" {
        return sweep(sim, None);
    }
    sim.spawn_all()?;
    if let Some(completed) = cut(name, "raft-election-cut-", 4) {
        election(&mut sim, completed)?;
    } else if let Some(completed) = cut(name, "raft-higher-term-cut-", 4) {
        higher_term(&mut sim, completed)?;
    } else if let Some(completed) = cut(name, "raft-log-cut-", 3) {
        conflicting_log(&mut sim, completed)?;
    } else {
        match name {
            "raft-volatile-leader" => volatile_pair(&mut sim, false)?,
            "raft-volatile-candidate" => volatile_pair(&mut sim, true)?,
            "raft-old-envelope" => old_envelope(&mut sim)?,
            "raft-relearning" => relearning(&mut sim)?,
            _ => return Err(format!("unknown Raft replacement scenario {name}")),
        }
    }
    sim.finalize("horizon")?;
    Ok(sim)
}

/// The uncut baseline closes after tick 4. A case arms one baseline input before
/// any dispatch, recovers once at its next complete step boundary, and follows
/// the same one-client schedule through tick 6. This is not recursive search.
pub fn sweep_case(
    cut: Option<(NodeId, InputId, usize)>,
    output: Box<dyn Write>,
) -> Result<Simulator> {
    sweep(
        Simulator::new(header("raft-cut-sweep")?, output, factory)?,
        cut,
    )
}

pub(crate) fn sweep(
    mut sim: Simulator,
    cut: Option<(NodeId, InputId, usize)>,
) -> Result<Simulator> {
    sim.spawn_all()?;
    if let Some((node, input, completed)) = cut {
        sim.arm_crash(node, input, completed)?;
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
        if tick == 3 {
            sim.client_message(NodeId(0), propose(json!("sweep")))?;
            if let Some((node, _, _)) = cut
                && sim.live_incarnation(node).is_none()
            {
                sim.recover(node)?;
            }
        }
    }
    if sim.crash_arm().is_some() {
        return Err("Raft sweep cut did not reach its declared baseline input".into());
    }
    sim.finalize("horizon")?;
    Ok(sim)
}
