use quorum::projection::Tape;
use quorum::replay::{self, Mode};
use quorum::tape::{self, Event};
use quorum::{InputId, NodeId, Simulator, bridge, multi_paxos, scenarios};
use serde_json::json;
use std::io;

fn paired(name: &str) -> bridge::Pair {
    bridge::capture(name, None).unwrap()
}

#[test]
fn every_old_controller_replays_on_both_hosts() {
    let mut runs = 0;
    for name in scenarios::names()
        .filter(|s| scenarios::header(s).unwrap().schema == 2)
        .chain(bridge::cases::NAMES)
    {
        let pair = bridge::capture(name, None).unwrap_or_else(|e| panic!("{name}: {e}"));
        let r = &pair.report;
        assert_eq!(r.old.uncertified_answers + r.timed.uncertified_answers, 0);
        assert_eq!(
            r.old.completed_answers + r.starts.len(),
            r.timed.completed_answers
        );
        assert!(r.inputs.windows(2).all(|w| w[0] < w[1]));
        assert!(r.desires.windows(2).all(|w| w[0] < w[1]));
        assert!(r.lines.windows(2).all(|w| w[0] < w[1]));
        let rows = tape::decode(&pair.old).unwrap();
        assert_eq!(r.lines.len(), rows.len());
        assert_eq!(
            r.cuts.len(),
            rows.iter().filter(|e| e.what == "arm_crash").count()
        );
        runs += 1;
    }
    assert_eq!(runs, 60);
}

#[test]
fn aligned_successors_and_zero_interval_keep_the_old_phase() {
    let pair = paired("bridge-alignment");
    let s = Tape::read(&pair.timed).unwrap();
    for (node, at, first) in [(1, 4, 6), (2, 9, 12)] {
        let mut turns = s.rows.iter().filter(|r| {
            r.what == "dispatch" && r.fields["to"] == node && r.fields["incarnation"] == 1
        });
        let start = turns.next().unwrap();
        assert_eq!((start.why.as_str(), start.when), ("start", at));
        assert_eq!(turns.find(|r| r.why == "wake").unwrap().when, first);
    }
    let dropped = s
        .rows
        .iter()
        .find(|r| r.what == "drop" && r.why == "client")
        .unwrap();
    assert_eq!(
        pair.report.input(InputId(3)).unwrap(),
        dropped.get("input_id").unwrap()
    );
    let zero = paired("paxos-client-only");
    assert!(zero.report.schedules.is_empty());
    let z = Tape::read(&zero.timed).unwrap();
    assert!(!z.rows.iter().any(|r| r.why == "wake"));
    let first = paired("paxos-first-tick");
    let t = Tape::read(&first.timed).unwrap();
    assert_eq!(
        t.rows
            .iter()
            .filter(|e| e.what == "dispatch" && e.why == "client" && e.when == 0)
            .count(),
        2
    );
    assert_eq!(
        t.rows
            .iter()
            .find(|e| e.what == "desire" && e.why == "save")
            .unwrap()
            .when,
        1
    );
}

#[test]
fn period_cuts_reconstruct_off_boundary_and_rejoin_the_original_grid() {
    for (family, multiple) in [("raft", 2), ("paxos", 1)] {
        for period in [2, 5] {
            let p = paired(&format!("bridge-{family}-{period}"));
            let [(old, new)] = p.report.cuts.as_slice() else {
                panic!("missing mapped cut")
            };
            let at = period * multiple;
            for (arm, bytes, kind) in [(old, &p.old, "tick"), (new, &p.timed, "wake")] {
                let t = Tape::read(bytes).unwrap();
                let dispatch = &t.rows[t.projection.input_lines[&arm.input_id] - 1];
                assert_eq!(
                    (dispatch.why.as_str(), dispatch.when, arm.completed_results),
                    (kind, at, 2)
                );
                let recovery = t.rows.iter().find(|r| r.what == "recover").unwrap();
                assert_eq!(recovery.when, at + 1);
                let next = t
                    .rows
                    .iter()
                    .find(|r| {
                        r.what == "dispatch"
                            && r.why == kind
                            && r.fields["to"] == 0
                            && r.fields["incarnation"] == 1
                    })
                    .unwrap();
                assert_eq!(next.when, at + period);
                let delays: std::collections::BTreeSet<u64> =
                    t.rows.iter().filter_map(|r| r.get("delay").ok()).collect();
                assert_eq!(delays.len(), 3);
            }
        }
    }
    let zero = paired("bridge-raft-zero");
    assert!(zero.report.schedules.is_empty() && zero.report.inputs.is_empty());
    assert_eq!(zero.report.starts.len(), 3);
}

#[test]
fn a_leader_client_cut_saves_the_entry_and_abandons_only_the_send() {
    let p = paired("bridge-leader-client");
    let [(old, new)] = p.report.cuts.as_slice() else {
        panic!("missing client cut")
    };
    for (arm, bytes) in [(old, &p.old), (new, &p.timed)] {
        let t = Tape::read(bytes).unwrap();
        let i = t.projection.input_lines[&arm.input_id] - 1;
        assert_eq!(t.rows[i].why, "client");
        assert_eq!(arm.completed_results, 1);
        let save = &t.rows[i + 1];
        let send = &t.rows[i + 2];
        assert_eq!(save.fields["record"]["entry"], "client-cut");
        assert_eq!(send.fields["message"]["type"], "append_entries");
        assert!(t.projection.persistent[&NodeId(0)].contains(&save.fields["record"]));
        assert_eq!(
            t.projection.abandoned[&arm.input_id],
            [send.get("desire_id").unwrap()]
        );
        assert!(t.projection.answers[&arm.input_id].schedule.is_none());
    }
}

#[test]
fn conflicting_memberships_refuse_a_message_before_the_tick_phase() {
    for (name, when, registration, due) in [
        ("bridge-refusal-1", 5, 5, vec![NodeId(0), NodeId(1)]),
        ("bridge-refusal-3", 7, 9, vec![]),
    ] {
        let p = paired(name);
        let old = Tape::read(&p.old).unwrap().projection.account();
        assert_eq!(old.due_ticks, due);
        let t = Tape::read(&p.timed).unwrap();
        let result = &t.rows[t.rows.len() - 2];
        assert_eq!((result.when, result.why.as_str()), (when, "commit"));
        assert_eq!(result.fields["reason"], "split_brain");
        assert_eq!(result.fields["outcome"], "refused");
        assert_eq!(t.rows.last().unwrap().fields["reason"], "refused");
        let account = t.projection.account();
        let input = p.report.input(old.active_input.unwrap()).unwrap();
        assert_eq!(account.active_input, Some(input));
        assert_eq!(t.rows[t.projection.input_lines[&input] - 1].why, "message");
        assert_eq!(account.unreached_desires.len(), 1);
        assert_eq!(
            account.unreached_desires[0],
            p.report.desires[old.unreached_desires[0].0 as usize]
        );
        let time = account.time.unwrap();
        assert!(time.due_wakes.is_empty());
        assert!(
            time.clocks
                .values()
                .all(|c| c.registration == Some(quorum::time::LocalTime(registration)))
        );
    }
}

#[test]
fn first_election_and_reservation_cut_before_the_new_schedule_even_at_four() {
    for (prefix, tick, kinds) in [
        (
            "raft-election-cut-",
            2,
            ["current_term", "voted_for", "request_vote", "request_vote"],
        ),
        (
            "paxos-reservation-cut-",
            1,
            ["campaign_reserved", "prepare", "prepare", "prepare"],
        ),
    ] {
        for count in 0..=4 {
            let p = paired(&format!("{prefix}{count}"));
            let [(old, new)] = p.report.cuts.as_slice() else {
                panic!("missing cut")
            };
            for (cut, bytes, timed) in [(old, &p.old, false), (new, &p.timed, true)] {
                let t = Tape::read(bytes).unwrap();
                assert_eq!((cut.node, cut.completed_results), (NodeId(0), count));
                let i = t.projection.input_lines[&cut.input_id] - 1;
                let dispatch = &t.rows[i];
                assert_eq!(dispatch.when, tick);
                assert_eq!(dispatch.why, if timed { "wake" } else { "tick" });
                let batch = &t.rows[i + 1..i + 5];
                for (row, kind) in batch.iter().zip(kinds) {
                    assert_eq!(row.what, "desire");
                    assert_eq!(
                        if row.why == "save" {
                            &row.fields["record"]["record"]
                        } else {
                            &row.fields["message"]["type"]
                        },
                        kind
                    );
                }
                let crash = t.rows[i..].iter().find(|r| r.what == "crash").unwrap();
                assert_eq!(
                    crash.fields["abandoned_desires"].as_array().unwrap().len(),
                    4 - count + usize::from(timed)
                );
                assert_eq!(crash.fields["input_id"].is_null(), !timed && count == 4);
                let recovered = &t.rows[crash.seq as usize + 1..]
                    .iter()
                    .find(|r| r.what == "recover")
                    .unwrap();
                assert_eq!(recovered.fields["node"], 0);
                assert_eq!(recovered.fields["outcome"], "fulfilled");
            }
        }
    }
}

#[test]
fn sweeps_map_every_old_answer_not_the_start_or_post_schedule_boundary() {
    for (name, want) in [("raft-cut-sweep", 38), ("paxos-cut-sweep", 28)] {
        let base = paired(name);
        let old = Tape::read(&base.old).unwrap();
        let mut n = 0;
        for a in old.projection.answers.values() {
            let mapped = base.report.input(a.input_id).unwrap();
            for k in 0..=a.desires.len() {
                let p = bridge::capture(name, Some((a.input_id, k))).unwrap();
                let [(x, y)] = p.report.cuts.as_slice() else {
                    panic!("wrong number of cuts")
                };
                assert_eq!(
                    (
                        x.input_id,
                        y.input_id,
                        x.completed_results,
                        y.completed_results
                    ),
                    (a.input_id, mapped, k, k)
                );
                for (bytes, reference) in [(&p.old, &base.old), (&p.timed, &base.timed)] {
                    let branch = tape::decode(bytes).unwrap();
                    let baseline = tape::decode(reference).unwrap();
                    let mut actual = branch
                        .iter()
                        .take_while(|r| r.what != "crash")
                        .filter(|r| r.what != "arm_crash")
                        .cloned()
                        .collect::<Vec<_>>();
                    for (i, row) in actual.iter_mut().enumerate() {
                        row.seq = i as u64;
                    }
                    assert_eq!(actual, baseline[..actual.len()]);
                }
                n += 1;
            }
        }
        assert_eq!(n, want);
    }
    assert!(bridge::capture("raft-cut-sweep", Some((InputId(1), 1))).is_err());
}

#[test]
fn abandoned_contents_must_pass_both_strict_replays() {
    let p = paired("raft-election-cut-0");
    for timed in [false, true] {
        let mut rows = tape::decode(if timed { &p.timed } else { &p.old }).unwrap();
        let desire = rows
            .iter_mut()
            .find(|r| {
                r.when == 2
                    && r.what == "desire"
                    && r.why == if timed { "schedule" } else { "save" }
            })
            .unwrap();
        if timed {
            desire.fields["deadline"] = json!(4);
        } else {
            desire.fields["record"]["term"] = json!(9);
        }
        let bytes = tape::encode(&rows);
        Tape::read(&bytes).unwrap();
        let e = if timed {
            bridge::compare(&p.old, &bytes)
        } else {
            bridge::compare(&bytes, &p.timed)
        };
        assert!(e.err().unwrap().contains("protocol divergence"));
    }
}

fn certified_timed(rows: &[Event]) -> Vec<u8> {
    let bytes = tape::encode(rows);
    let t = Tape::read(&bytes).unwrap();
    replay::timed(&t, Mode::Strict, scenarios::timed_factory).unwrap();
    bytes
}

#[test]
fn cutting_after_the_added_result_is_not_a_full_old_cut() {
    let p = paired("paxos-reservation-cut-4");
    let h = Tape::read(&p.timed).unwrap().projection.header.unwrap();
    let mut w = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory).unwrap();
    w.spawn_all().unwrap();
    for id in [4, 5] {
        w.crash(NodeId(id)).unwrap();
    }
    let node = NodeId(0);
    w.client_message(node, multi_paxos::propose(json!("predecessor-only")))
        .unwrap();
    w.arm_crash(node, w.next_input_id(), 5).unwrap();
    w.run(1).unwrap();
    w.recover(node).unwrap();
    w.client_message(node, multi_paxos::propose(json!("successor-only")))
        .unwrap();
    w.run(7).unwrap();
    w.finalize("horizon").unwrap();
    let changed = certified_timed(w.rows());
    let other = Tape::read(&p.timed).unwrap().projection;
    assert_eq!(other.persistent, *w.persistent());
    assert_eq!(other.chosen, *w.chosen());
    assert!(
        bridge::compare(&p.old, &changed)
            .err()
            .unwrap()
            .contains("arm_crash")
    );
}

#[test]
fn two_strict_histories_can_disagree_even_without_effects() {
    let p = paired("bridge-alignment");
    let mut rows = tape::decode(&p.timed).unwrap();
    // The dropped client never reaches the node. Edit both rows coherently.
    for row in rows.iter_mut().filter(|r| r.why == "client") {
        row.fields["message"] = json!({"input_id":3,"parent_desire_id":5});
    }
    let changed = certified_timed(&rows);
    assert!(
        bridge::compare(&p.old, &changed)
            .err()
            .unwrap()
            .contains("external")
    );
    let mut rows = tape::decode(&p.timed).unwrap();
    rows[0].fields["seed"] = json!(123);
    let changed = certified_timed(&rows);
    assert!(
        bridge::compare(&p.old, &changed)
            .err()
            .unwrap()
            .contains("header mismatch")
    );
    let mut rows = tape::decode(&p.timed).unwrap();
    rows.pop();
    let changed = certified_timed(&rows);
    assert!(
        bridge::compare(&p.old, &changed)
            .err()
            .unwrap()
            .contains("finalized")
    );
}

#[test]
fn an_offset_a_pause_or_a_missed_arm_cannot_certify_the_bridge() {
    let p = paired("paxos-client-only");
    for (fault, error) in [
        ("offset", "spawn"),
        ("pause", "pause"),
        ("arm", "unfired cut"),
    ] {
        let mut runs = Vec::new();
        for (bytes, timed) in [(&p.old, false), (&p.timed, true)] {
            let h = Tape::read(bytes).unwrap().projection.header.unwrap();
            let mut w = if timed {
                Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory).unwrap()
            } else {
                Simulator::new(h, Box::new(io::sink()), scenarios::factory).unwrap()
            };
            let owner = NodeId(0);
            w.spawn_with(
                owner,
                quorum::time::Start {
                    offset: u64::from(timed && fault == "offset"),
                    cut: None,
                },
            )
            .unwrap();
            if timed && fault == "pause" {
                w.pause(owner).unwrap();
                w.resume(owner).unwrap();
            }
            if fault == "arm" {
                w.arm_crash(owner, w.next_input_id(), 0).unwrap();
                w.client_message(NodeId(1), "dropped").unwrap();
            }
            w.finalize("horizon").unwrap();
            runs.push(tape::encode(w.rows()));
        }
        let reason = bridge::compare(&runs[0], &runs[1]).err().unwrap();
        assert!(reason.contains(error), "{reason}");
    }
}
