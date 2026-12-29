//! Raft Figure 8 control. In these three-node runs a
//!    term-1 majority at current_term=3 is legally overwritten by a term-4 leader
//!    (which itself still needs a term-4 entry before committing `y`), while a
//!    term-3 seal locks `x` in without re-tagging `x`'s term.
use quorum::projection::{Projection, Tape};
use quorum::raft::propose as raft_propose;
use quorum::replay::{self, Mode};
use quorum::tape::{self, Event, Header, NodeSpec, WorldConfig};
use quorum::{Desire, InputId, NodeId, Result, Simulator, Slot};
use quorum::{scenarios, vote};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io;

// ---------------------------------------------------------------------------
// Shared tape inspection and view projections
// ---------------------------------------------------------------------------

fn chosen_count(sim: &Simulator) -> usize {
    sim.chosen().values().map(BTreeMap::len).sum()
}

fn to_tape(sim: &Simulator) -> Tape {
    Tape::read(&tape::encode(sim.rows())).expect("valid tape")
}

fn check_all_prefixes(tape: &Tape) -> Projection {
    let mut prefix = Projection::default();
    for row in &tape.rows {
        prefix.apply(row).expect("valid row prefix");
    }
    prefix
}

fn desires_of(tape: &Tape, id: InputId) -> Vec<Desire> {
    tape.projection.answers[&id]
        .desires
        .iter()
        .map(|(_, d)| d.clone())
        .collect()
}

/// Raw view seen by `node` up through `through_seq` (inclusive): exact Rust
/// `Input` values (including host-assigned `InputId`s, `MessageId`s, and ticks)
/// plus the node's own fulfilled durable records in order.
fn raw_view_s2(tape: &Tape, node: NodeId, through_seq: u64) -> Value {
    let mut dispatches = Vec::new();
    let mut saves = Vec::new();
    for row in tape.rows.iter().filter(|r| r.seq <= through_seq) {
        if row.what == "dispatch" && row.get::<NodeId>("to").ok() == Some(node) {
            let input_id: InputId = row.get("input_id").unwrap();
            let input = &tape.projection.inputs[&input_id];
            dispatches.push(json!({
                "incarnation": row.fields["incarnation"],
                "when": row.when,
                "input": input,
            }));
        } else if row.what == "result"
            && row.why == "save"
            && row.fields["outcome"] == "fulfilled"
            && row.get::<NodeId>("node").ok() == Some(node)
        {
            saves.push(row.fields["record"].clone());
        }
    }
    json!({"dispatches": dispatches, "saves": saves})
}

/// Externally observable answer history of `node` through `through_seq`:
/// every closed answer's protocol desires paired with its fulfilled durable
/// saves. This observes tape outputs only, NOT private in-memory struct fields.
fn answer_history(tape: &Tape, node: NodeId, through_seq: u64) -> Value {
    let mut answers = Vec::new();
    let mut saves = Vec::new();
    for row in tape.rows.iter().filter(|r| r.seq <= through_seq) {
        if row.what == "close"
            && row.why == "receive"
            && row.get::<NodeId>("node").ok() == Some(node)
        {
            let id: InputId = row.get("input_id").unwrap();
            answers.push(json!({
                "incarnation": row.fields["incarnation"],
                "desires": desires_of(tape, id),
            }));
        } else if row.what == "result"
            && row.why == "save"
            && row.fields["outcome"] == "fulfilled"
            && row.get::<NodeId>("node").ok() == Some(node)
        {
            saves.push(row.fields["record"].clone());
        }
    }
    json!({"answers": answers, "saves": saves})
}

fn find_dispatch<'a>(
    tape: &'a Tape,
    to: i32,
    from: i32,
    kind: &str,
    term: u64,
    extra: impl Fn(&Event) -> bool,
) -> Option<&'a Event> {
    tape.rows.iter().find(|r| {
        r.what == "dispatch"
            && r.why == "message"
            && r.fields["to"] == to
            && r.fields["from"] == from
            && r.fields["message"]["type"] == kind
            && r.fields["message"]["term"] == term
            && extra(r)
    })
}

fn raft_log_from_saves(saves: &[Value]) -> Vec<(u64, Value)> {
    let mut log = Vec::new();
    for rec in saves {
        match rec["record"].as_str() {
            Some("log_append") => {
                log.push((rec["term"].as_u64().unwrap(), rec["entry"].clone()));
            }
            Some("log_truncate") => {
                log.truncate(rec["len"].as_u64().unwrap() as usize);
            }
            _ => {}
        }
    }
    log
}

// ---------------------------------------------------------------------------
// 3-node Raft Figure 8 term-cut harness (schema 2, honest RaftNode)
// ---------------------------------------------------------------------------

fn raft_header(name: &str) -> Header {
    let timeouts = [(0, 2u64), (1, 2), (2, 50)];
    let specs = timeouts
        .into_iter()
        .map(|(id, timeout)| NodeSpec {
            node: NodeId(id),
            algorithm: "raft".into(),
            config: json!({"count": 3, "election_timeout": timeout}),
        })
        .collect();
    let mut h = Header::new(
        name,
        42,
        WorldConfig {
            base_latency: 1,
            jitter: 0,
            tick_interval: 1,
            deadlock_threshold: 200,
        },
        specs,
        vec![NodeId(0), NodeId(1), NodeId(2)],
    );
    h.schema = 2;
    h
}

/// Arm a crash on the next matching message or client dispatch for `to` during
/// the upcoming step, or directly on an immediate `client_message` call.
fn step_until(
    sim: &mut Simulator,
    limit: u64,
    mut pred: impl FnMut(&Simulator) -> bool,
) -> Result<()> {
    while sim.tick() < limit {
        if pred(sim) {
            return Ok(());
        }
        if !sim.step()? {
            return Ok(());
        }
    }
    if pred(sim) {
        Ok(())
    } else {
        Err(format!("condition not met by tick {limit}"))
    }
}

fn has_dispatch(sim: &Simulator, to: i32, from: i32, kind: &str, term: u64) -> bool {
    sim.rows().iter().any(|r| {
        r.what == "dispatch"
            && r.why == "message"
            && r.fields["to"] == to
            && r.fields["from"] == from
            && r.fields["message"]["type"] == kind
            && r.fields["message"]["term"] == term
    })
}

fn has_ack(sim: &Simulator, to: i32, from: i32, term: u64, match_index: i64) -> bool {
    sim.rows().iter().any(|r| {
        r.what == "dispatch"
            && r.why == "message"
            && r.fields["to"] == to
            && r.fields["from"] == from
            && r.fields["message"]["type"] == "append_entries_response"
            && r.fields["message"]["term"] == term
            && r.fields["message"]["success"] == true
            && r.fields["message"]["match_index"] == match_index
    })
}

/// Run the shared 3-node Raft prefix through the chair-measurable stop:
/// - Term 1: node 0 wins `{0,2}`, saves `(idx 0, term 1, "x")` locally, cut at K=1
///   before any AppendEntries leaves 0.
/// - Term 2: node 1 wins `{1,2}` (`2` moves to term 2 with empty log). Node 1
///   receives client `"y"` and is cut at `K=0` (World E: no term-2 entry saved)
///   or `K=1` (World F: `(idx 0, term 2, "y")` saved on dead `1`, zero Sends).
/// - Term 3: node 0 recovers, learns term 2 from `2`, wins term 3 on `{0,2}`,
///   replicates `(idx 0, term 1, "x")` to `2`, and stops on the exact step where
///   `0` receives `AppendEntriesResponse { term: 3, success: true, match_index: 0 }`.
///
/// Returns `(sim, stop_seq)` where `stop_seq` is the row sequence of `0`'s
/// `close/receive` for that `AppendEntriesResponse`.
fn run_raft_to_unsealed_majority(name: &str, world_f_saves_y: bool) -> Result<(Simulator, u64)> {
    let mut sim = Simulator::new(raft_header(name), Box::new(io::sink()), scenarios::factory)?;
    sim.spawn_all()?;
    sim.crash(NodeId(1))?;

    // Phase A: node 0 wins term 1 with {0,2}.
    step_until(&mut sim, 20, |s| has_ack(s, 0, 2, 1, -1))?;
    // Arm cut at K=1 on client "x": save LogAppend(1, "x"), crash before Sends.
    sim.arm_crash(NodeId(0), sim.next_input_id(), 1)?;
    sim.client_message(NodeId(0), raft_propose(json!("x")))?;
    assert!(sim.live_incarnation(NodeId(0)).is_none());
    assert_eq!(
        raft_log_from_saves(&sim.persistent()[&NodeId(0)]),
        vec![(1, json!("x"))]
    );
    assert!(raft_log_from_saves(&sim.persistent()[&NodeId(2)]).is_empty());

    // Phase B: node 1 recovers, runs term 1 (rejected by 2) then wins term 2 on {1,2}.
    sim.recover(NodeId(1))?;
    step_until(&mut sim, 40, |s| has_ack(s, 1, 2, 2, -1))?;
    // Cut node 1 on client "y":
    //   World E: K=0 -> crashes before saving LogAppend(2, "y")
    //   World F: K=1 -> saves LogAppend(2, "y"), crashes before any Send
    let cut_k = usize::from(world_f_saves_y);
    sim.arm_crash(NodeId(1), sim.next_input_id(), cut_k)?;
    sim.client_message(NodeId(1), raft_propose(json!("y")))?;
    assert!(sim.live_incarnation(NodeId(1)).is_none());
    assert_eq!(
        raft_log_from_saves(&sim.persistent()[&NodeId(1)]),
        if world_f_saves_y {
            vec![(2, json!("y"))]
        } else {
            vec![]
        }
    );

    // Phase C: node 0 recovers, learns term 2 from 2, wins term 3 on {0,2},
    // replicates (0, term 1, "x") to 2, and receives match_index=0 ack from 2.
    sim.recover(NodeId(0))?;
    step_until(&mut sim, 80, |s| has_ack(s, 0, 2, 3, 0))?;
    let ack_dispatch = sim
        .rows()
        .iter()
        .find(|r| {
            r.what == "dispatch"
                && r.why == "message"
                && r.fields["to"] == 0
                && r.fields["from"] == 2
                && r.fields["message"]["type"] == "append_entries_response"
                && r.fields["message"]["term"] == 3
                && r.fields["message"]["success"] == true
                && r.fields["message"]["match_index"] == 0
        })
        .expect("term-3 ack for slot 0");
    let ack_input: InputId = ack_dispatch.get("input_id").unwrap();
    let stop_seq = sim
        .rows()
        .iter()
        .find(|r| {
            r.what == "close"
                && r.why == "receive"
                && r.fields["node"] == 0
                && r.get::<InputId>("input_id").ok() == Some(ack_input)
        })
        .expect("close of term-3 ack")
        .seq;

    Ok((sim, stop_seq))
}

#[test]
fn raft_honest_term_cut_erases_unsealed_majority_and_needs_term_4_to_commit_y() {
    // 1. Run both World E (dead 1 has empty log) and World F (dead 1 saved (2, "y"))
    //    to the exact chair-measurable stop: 0 receives match_index=0 in term 3.
    let (mut sim_e, stop_e) = run_raft_to_unsealed_majority("raft-two-maj-world-e", false).unwrap();
    let (mut sim_f, stop_f) = run_raft_to_unsealed_majority("raft-two-maj-world-f", true).unwrap();

    // At the stop, BOTH World E and World F have (idx 0, term 1, "x") on a
    // majority {0, 2}, both at current_term=3, and ZERO Commits anywhere.
    for sim in [&sim_e, &sim_f] {
        assert_eq!(
            raft_log_from_saves(&sim.persistent()[&NodeId(0)]),
            vec![(1, json!("x"))]
        );
        assert_eq!(
            raft_log_from_saves(&sim.persistent()[&NodeId(2)]),
            vec![(1, json!("x"))]
        );
        assert_eq!(
            chosen_count(sim),
            0,
            "honest Raft must not commit term-1 x in term 3"
        );
    }

    // Check raw_view and answer_history on BOTH 0 and 2:
    // Because World E and World F differ by one local Save on dead 1 and zero
    // messages, EVEN raw_view (including global InputIds!) is byte-for-byte identical.
    let snap_e = to_tape(&sim_e);
    let snap_f = to_tape(&sim_f);
    for node in [NodeId(0), NodeId(2)] {
        assert_eq!(
            raw_view_s2(&snap_e, node, stop_e),
            raw_view_s2(&snap_f, node, stop_f),
            "even raw_view (with InputIds) matches on node {}",
            node.0
        );
        assert_eq!(
            answer_history(&snap_e, node, stop_e),
            answer_history(&snap_f, node, stop_f),
        );
    }

    // 2. Continuation in World E: 0 crashes unsealed, 1 recovers (empty log) and
    //    campaigns in term 4. Actual follower 2 MUST reject 1's vote request!
    sim_e.crash(NodeId(0)).unwrap();
    sim_e.recover(NodeId(1)).unwrap();
    step_until(&mut sim_e, 140, |s| {
        has_dispatch(s, 1, 2, "request_vote_response", 4)
    })
    .unwrap();
    sim_e.finalize("horizon").unwrap();
    let tape_e = to_tape(&sim_e);
    check_all_prefixes(&tape_e);
    assert_eq!(
        replay::replay(&tape_e, Mode::Strict, scenarios::factory)
            .unwrap()
            .uncertified_answers,
        0
    );
    vote::verify(&tape_e).unwrap();
    let vote_e = find_dispatch(&tape_e, 1, 2, "request_vote_response", 4, |_| true).unwrap();
    assert_eq!(
        vote_e.fields["message"]["vote_granted"], false,
        "World E: follower 2 rejects empty-log rival 1 in term 4"
    );
    assert_eq!(
        raft_log_from_saves(&sim_e.persistent()[&NodeId(2)]),
        vec![(1, json!("x"))],
        "World E: x survives on follower 2"
    );

    // 3. Continuation in World F: 0 crashes unsealed, 1 recovers with [(2, "y")]
    //    and campaigns in term 4. Actual follower 2 GRANTS the vote (term 2 > term 1)
    //    and TRUNCATES (1, "x") off its disk, replacing it with (2, "y")!
    sim_f.crash(NodeId(0)).unwrap();
    sim_f.recover(NodeId(1)).unwrap();
    step_until(&mut sim_f, 140, |s| has_ack(s, 1, 2, 4, 0)).unwrap();

    // Replicating (0, term 2, "y") onto majority {1, 2} in term 4
    // STILL does NOT commit "y" — term-4 leader 1 needs a term-4 entry first!
    assert_eq!(
        raft_log_from_saves(&sim_f.persistent()[&NodeId(2)]),
        vec![(2, json!("y"))],
        "World F: follower 2 truncated majority-replicated (1, x) and saved (2, y)"
    );
    assert_eq!(
        chosen_count(&sim_f),
        0,
        "term-4 leader must NOT commit term-2 y before a term-4 entry reaches majority"
    );

    // Now feed a term-4 entry "z" to leader 1: replicating (1, term 4, "z") to 2
    // finally commits BOTH slot 0 ("y") and slot 1 ("z")!
    sim_f
        .client_message(NodeId(1), raft_propose(json!("z")))
        .unwrap();
    step_until(&mut sim_f, 160, |s| {
        s.chosen().get(&NodeId(2)).is_some_and(|m| {
            m.get(&Slot(0)) == Some(&json!("y")) && m.get(&Slot(1)) == Some(&json!("z"))
        })
    })
    .unwrap();
    sim_f.finalize("horizon").unwrap();

    let tape_f = to_tape(&sim_f);
    check_all_prefixes(&tape_f);
    assert_eq!(
        replay::replay(&tape_f, Mode::Strict, scenarios::factory)
            .unwrap()
            .uncertified_answers,
        0
    );
    vote::verify(&tape_f).unwrap();

    // Verify follower 2's actual vote grant and LogTruncate row on the tape.
    let vote_f = find_dispatch(&tape_f, 1, 2, "request_vote_response", 4, |_| true).unwrap();
    assert_eq!(
        vote_f.fields["message"]["vote_granted"], true,
        "World F: follower 2 at current_term=3 grants term-4 vote to rival 1 with term-2 log"
    );
    assert!(
        tape_f.rows.iter().any(|r| r.what == "result"
            && r.why == "save"
            && r.fields["node"] == 2
            && r.fields["outcome"] == "fulfilled"
            && r.fields["record"] == json!({"record": "log_truncate", "len": 0})),
        "World F: tape witnesses follower 2 truncating majority-replicated (1, x)"
    );
    assert_eq!(sim_f.chosen()[&NodeId(1)][&Slot(0)], json!("y"));
    assert_eq!(sim_f.chosen()[&NodeId(2)][&Slot(0)], json!("y"));
}

#[test]
fn raft_honest_term_3_seal_locks_in_term_1_entry_without_retagging_it() {
    // Same World F prefix through the unsealed majority stop.
    let (mut sim_f, _stop_f) =
        run_raft_to_unsealed_majority("raft-two-maj-world-f-sealed", true).unwrap();

    // Before crashing, leader 0 appends a term-3 entry ("seal") and replicates it to 2.
    sim_f
        .client_message(NodeId(0), raft_propose(json!("seal")))
        .unwrap();
    step_until(&mut sim_f, 110, |s| {
        s.chosen().get(&NodeId(2)).is_some_and(|m| {
            m.get(&Slot(0)) == Some(&json!("x")) && m.get(&Slot(1)) == Some(&json!("seal"))
        })
    })
    .unwrap();

    // Crucial Raft vs Paxos contrast: slot 0 STILL carries term 1 on both disks!
    assert_eq!(
        raft_log_from_saves(&sim_f.persistent()[&NodeId(0)]),
        vec![(1, json!("x")), (3, json!("seal"))]
    );
    assert_eq!(
        raft_log_from_saves(&sim_f.persistent()[&NodeId(2)]),
        vec![(1, json!("x")), (3, json!("seal"))]
    );

    // Now 0 crashes and World F's rival 1 ([(2, "y")]) recovers and campaigns in term 4.
    sim_f.crash(NodeId(0)).unwrap();
    sim_f.recover(NodeId(1)).unwrap();
    step_until(&mut sim_f, 180, |s| {
        has_dispatch(s, 1, 2, "request_vote_response", 4)
    })
    .unwrap();
    sim_f.finalize("horizon").unwrap();

    let tape = to_tape(&sim_f);
    check_all_prefixes(&tape);
    assert_eq!(
        replay::replay(&tape, Mode::Strict, scenarios::factory)
            .unwrap()
            .uncertified_answers,
        0
    );
    vote::verify(&tape).unwrap();

    let vote_resp = find_dispatch(&tape, 1, 2, "request_vote_response", 4, |_| true).unwrap();
    assert_eq!(
        vote_resp.fields["message"]["vote_granted"], false,
        "sealed tail (last_log_term=3 > 2) makes follower 2 reject rival 1 in term 4"
    );
    assert_eq!(sim_f.chosen()[&NodeId(0)][&Slot(0)], json!("x"));
    assert_eq!(sim_f.chosen()[&NodeId(2)][&Slot(0)], json!("x"));
}
