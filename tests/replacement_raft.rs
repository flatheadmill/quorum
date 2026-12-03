use quorum::projection::{Projection, Tape};
use quorum::raft::propose;
use quorum::replacement_raft::{self, SCENARIOS};
use quorum::replay::{self, Mode};
use quorum::tape::{self, Event};
use quorum::{
    Context, CrashArm, Desire, DesireId, Incarnation, Input, InputId, Node, NodeId, Slot,
};
use quorum::{scenarios, vote};
use serde_json::{Value, json};
use std::{fs, io, path::Path};

fn source(sim: &quorum::Simulator) -> Tape {
    Tape::read(&tape::encode(sim.rows())).unwrap()
}

fn capture(name: &str) -> Tape {
    let sim = replacement_raft::capture(name, Box::new(io::sink())).unwrap();
    sim.check_projection().unwrap();
    source(&sim)
}

fn evidence(tape: &Tape) -> vote::Report {
    // Applying each successive row validates every complete-row prefix without
    // repeatedly allocating and reparsing all of its earlier rows.
    let mut prefix = Projection::default();
    for row in &tape.rows {
        prefix.apply(row).unwrap();
    }
    assert!(prefix.finalized);
    assert!(prefix.crash_arm.is_none());
    let report = replay::replay(tape, Mode::Strict, scenarios::factory).unwrap();
    assert_eq!(report.uncertified_answers, 0);
    vote::verify(tape).unwrap()
}

fn retain(name: &str, tape: &Tape, judgments: Value) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/replacement-evidence");
    let path = root.join(format!("{name}.jsonl"));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, tape::encode(&tape.rows)).unwrap();
    fs::write(
        root.join(format!("{name}.expect.json")),
        serde_json::to_vec_pretty(&json!({
            "source_sha256":tape.sha256,"judgments":judgments
        }))
        .unwrap(),
    )
    .unwrap();
}

fn save(record: Value) -> Desire {
    Desire::Save { record }
}

fn send(to: i32, message: Value) -> Desire {
    Desire::Send {
        to: NodeId(to),
        message,
    }
}

fn term(term: u64) -> Value {
    json!({"record":"current_term","term":term})
}

fn voted(term: u64, node: i32) -> Value {
    json!({"record":"voted_for","term":term,"voted_for":node})
}

fn clear(term: u64) -> Value {
    json!({"record":"cleared_vote","term":term})
}

fn append(term: u64, entry: &str) -> Value {
    json!({"record":"log_append","term":term,"entry":entry})
}

fn vote_request(term: u64, candidate: i32) -> Value {
    json!({"type":"request_vote","term":term,"candidate_id":candidate,
        "last_log_index":-1,"last_log_term":null})
}

fn vote_response(term: u64, granted: bool) -> Value {
    json!({"type":"request_vote_response","term":term,"vote_granted":granted})
}

fn append_response(term: u64, index: i64) -> Value {
    json!({"type":"append_entries_response","term":term,"success":true,"match_index":index})
}

fn heartbeat(term: u64, leader: i32, previous: i64, previous_term: Value, commit: i64) -> Value {
    json!({"type":"append_entries","term":term,"leader_id":leader,
        "prev_log_index":previous,"prev_log_term":previous_term,"entries":[],"leader_commit":commit})
}

fn desires(tape: &Tape, id: InputId) -> Vec<Desire> {
    tape.projection.answers[&id]
        .desires
        .iter()
        .map(|(_, desire)| desire.clone())
        .collect()
}

fn peer_input(tape: &Tape, to: i32, from: i32, term: u64, kind: &str, incarnation: u64) -> InputId {
    tape.projection
        .inputs
        .iter()
        .find_map(|(&id, input)| {
            let Input::Message { envelope, .. } = input else {
                return None;
            };
            (envelope.to == NodeId(to)
                && envelope.from == NodeId(from)
                && envelope.payload["type"] == kind
                && envelope.payload["term"] == term
                && tape.projection.answers[&id].incarnation == Incarnation(incarnation))
            .then_some(id)
        })
        .unwrap()
}

fn cut_evidence(tape: &Tape, completed: usize, before: &[Value], expected: Vec<Desire>) -> InputId {
    let crash_index = tape
        .rows
        .iter()
        .position(|row| row.what == "crash" && row.value("cut").unwrap() != Value::Null)
        .unwrap();
    let crash = &tape.rows[crash_index];
    let arm: CrashArm = crash.get("cut").unwrap();
    assert_eq!(arm.completed_results, completed);
    assert_eq!(desires(tape, arm.input_id), expected);
    let answer = &tape.projection.answers[&arm.input_id];
    let abandoned: Vec<_> = answer.desires[completed..]
        .iter()
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(
        crash.get::<Vec<DesireId>>("abandoned_desires").unwrap(),
        abandoned
    );
    assert_eq!(
        crash.get::<Option<InputId>>("input_id").unwrap(),
        (completed < expected.len()).then_some(arm.input_id)
    );
    for id in &abandoned {
        assert!(!tape.rows.iter().any(|row| {
            matches!(row.what.as_str(), "attempt" | "result")
                && row.get::<DesireId>("desire_id").unwrap() == *id
        }));
    }
    let results: Vec<_> = tape
        .rows
        .iter()
        .filter(|row| {
            row.what == "result" && row.get::<InputId>("parent_input_id").unwrap() == arm.input_id
        })
        .map(|row| row.get::<DesireId>("desire_id").unwrap())
        .collect();
    assert_eq!(
        results,
        answer.desires[..completed]
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>()
    );
    let mut records = before.to_vec();
    records.extend(expected[..completed].iter().filter_map(|desire| {
        if let Desire::Save { record } = desire {
            Some(record.clone())
        } else {
            None
        }
    }));
    let before_crash = Projection::from_rows(&tape.rows[..crash_index]).unwrap();
    if completed < expected.len() {
        assert_eq!(before_crash.tail(), "interrupted_drain");
    } else {
        assert!(before_crash.account().active_input.is_none());
    }
    let prefix = Projection::from_rows(&tape.rows[..=crash_index]).unwrap();
    assert_eq!(prefix.persistent[&arm.node], records);
    assert!(prefix.account().active_input.is_none());
    assert_eq!(
        prefix.account().due_messages,
        before_crash.account().due_messages
    );
    assert_eq!(
        prefix.account().due_ticks,
        before_crash
            .account()
            .due_ticks
            .into_iter()
            .filter(|node| *node != arm.node)
            .collect::<Vec<_>>()
    );
    let recover = tape.rows[crash_index + 1..]
        .iter()
        .find(|row| row.what == "recover")
        .unwrap();
    assert_eq!(recover.get::<usize>("save_count").unwrap(), records.len());
    assert_eq!(
        recover.get::<String>("save_prefix_sha256").unwrap(),
        tape::save_prefix_hash(&records)
    );
    assert_eq!(recover.get::<String>("outcome").unwrap(), "fulfilled");
    arm.input_id
}

#[test]
fn every_named_native_capture_has_prefix_replay_and_independent_vote_evidence() {
    for &name in SCENARIOS {
        let tape = capture(name);
        assert_eq!(tape.projection.header.as_ref().unwrap().schema, 2);
        evidence(&tape);
    }
}

#[test]
fn election_cuts_distinguish_empty_term_only_and_saved_vote_before_any_reply() {
    for completed in 0..=4 {
        let tape = capture(&format!("raft-election-cut-{completed}"));
        cut_evidence(
            &tape,
            completed,
            &[],
            vec![
                save(term(1)),
                save(voted(1, 0)),
                send(1, vote_request(1, 0)),
                send(2, vote_request(1, 0)),
            ],
        );
        let probe = peer_input(&tape, 0, 1, 1, "request_vote", 1);
        // Comparator: empty state at K0; full predecessor at K>=2. K1 knows
        // term 1 but has no vote, so its grant omits the empty state's term saves.
        let expected = match completed {
            0 => vec![
                save(term(1)),
                save(clear(1)),
                save(voted(1, 1)),
                send(1, vote_response(1, true)),
            ],
            1 => vec![save(voted(1, 1)), send(1, vote_response(1, true))],
            _ => vec![send(1, vote_response(1, false))],
        };
        assert_eq!(desires(&tape, probe), expected);
        let report = evidence(&tape);
        assert_eq!(report.grants.len(), usize::from(completed < 2));
        if let Some(grant) = report.grants.first() {
            assert_eq!(
                (grant.node, grant.term, grant.candidate),
                (NodeId(0), 1, NodeId(1))
            );
        }
    }
}

#[test]
fn higher_current_term_releases_the_old_vote_before_clear_or_new_vote_fulfills() {
    for completed in 0..=4 {
        let tape = capture(&format!("raft-higher-term-cut-{completed}"));
        cut_evidence(
            &tape,
            completed,
            &[term(1), voted(1, 0)],
            vec![
                save(term(2)),
                save(clear(2)),
                save(voted(2, 1)),
                send(1, vote_response(2, true)),
            ],
        );
        let probe = peer_input(&tape, 0, 2, 2, "request_vote", 2);
        // Comparator: the prior term-1/self-vote prefix at K0, the full
        // predecessor's term-2/vote-1 state at K>=3, and the term-only prefix.
        let expected = match completed {
            0 => vec![
                save(term(2)),
                save(clear(2)),
                save(voted(2, 2)),
                send(2, vote_response(2, true)),
            ],
            1 | 2 => vec![save(voted(2, 2)), send(2, vote_response(2, true))],
            _ => vec![send(2, vote_response(2, false))],
        };
        assert_eq!(desires(&tape, probe), expected);
        let report = evidence(&tape);
        let candidates: Vec<_> = report
            .grants
            .iter()
            .map(|grant| (grant.term, grant.candidate))
            .collect();
        assert_eq!(
            candidates,
            match completed {
                0..=2 => vec![(2, NodeId(2))],
                3 => vec![],
                _ => vec![(2, NodeId(1))],
            }
        );
    }
}

#[test]
fn conflicting_log_cuts_keep_truncate_and_append_separate_from_the_response() {
    for completed in 0..=3 {
        let tape = capture(&format!("raft-log-cut-{completed}"));
        cut_evidence(
            &tape,
            completed,
            &[term(1), voted(1, 0), append(1, "old"), term(2), clear(2)],
            vec![
                save(json!({"record":"log_truncate","len":0})),
                save(append(2, "new")),
                send(1, append_response(2, 0)),
            ],
        );
        let probe = peer_input(&tape, 0, 1, 2, "append_entries", 2);
        // Comparator: different old prefix at K0, empty (truncated) log at K1,
        // and full predecessor log at K>=2. The saved append needs no re-save.
        let mut expected = match completed {
            0 => vec![
                save(json!({"record":"log_truncate","len":0})),
                save(append(2, "new")),
            ],
            1 => vec![save(append(2, "new"))],
            _ => vec![],
        };
        expected.push(Desire::Commit {
            slot: Slot(0),
            entry: json!("new"),
        });
        expected.push(send(1, append_response(2, 0)));
        assert_eq!(desires(&tape, probe), expected);
        assert_eq!(tape.projection.chosen[&NodeId(0)][&Slot(0)], "new");
        assert_eq!(evidence(&tape).grants.len(), 3);
    }
}

#[test]
fn identical_durability_replaces_genuinely_different_live_roles() {
    let leader = capture("raft-volatile-leader");
    let candidate = capture("raft-volatile-candidate");
    let tick_answer = |tape: &Tape| {
        let row = tape
            .rows
            .iter()
            .find(|row| {
                row.what == "dispatch"
                    && row.why == "tick"
                    && row.when == 15
                    && row.get::<NodeId>("to").unwrap() == NodeId(0)
            })
            .unwrap();
        desires(tape, row.get("input_id").unwrap())
    };
    assert_eq!(
        tick_answer(&leader),
        vec![
            send(1, heartbeat(1, 0, -1, Value::Null, -1)),
            send(2, heartbeat(1, 0, -1, Value::Null, -1)),
        ]
    );
    assert_eq!(tick_answer(&candidate), vec![]);
    for tape in [&leader, &candidate] {
        assert_eq!(
            tape.projection.persistent[&NodeId(0)],
            vec![term(1), voted(1, 0)]
        );
        assert_eq!(tape.projection.lifetimes[&NodeId(0)].len(), 2);
        assert_eq!(tape.projection.incarnations[&NodeId(0)], Incarnation(1));
        evidence(tape);
    }
    assert_eq!(
        leader.projection.header.as_ref().unwrap().nodes,
        candidate.projection.header.as_ref().unwrap().nodes
    );
    let probe = |tape: &Tape| {
        let (&id, input) = tape
            .projection
            .inputs
            .iter()
            .rev()
            .find(|(_, input)| matches!(input, Input::Client { .. }))
            .unwrap();
        let Input::Client { to, payload, .. } = input else {
            unreachable!()
        };
        assert_eq!(*to, NodeId(0));
        assert_eq!(*payload, propose(json!("after-replacement")));
        assert_eq!(tape.projection.answers[&id].incarnation, Incarnation(1));
        desires(tape, id)
    };
    assert_eq!(probe(&leader), vec![]);
    assert_eq!(probe(&leader), probe(&candidate));
}

#[test]
fn admitted_old_append_keeps_its_identity_and_ancestry_at_the_new_recipient() {
    let tape = capture("raft-old-envelope");
    let sent = tape
        .rows
        .iter()
        .find(|row| {
            row.what == "result"
                && row.why == "send"
                && row.get::<NodeId>("node").unwrap() == NodeId(0)
                && row.get::<NodeId>("to").unwrap() == NodeId(1)
                && row.value("message").unwrap()["entries"] == json!([[1, "old-envelope"]])
        })
        .unwrap();
    let id = sent.value("message_id").unwrap();
    let delivered = tape
        .rows
        .iter()
        .find(|row| {
            row.what == "dispatch" && row.why == "message" && row.value("message_id").unwrap() == id
        })
        .unwrap();
    let crash = tape.rows.iter().find(|row| row.what == "crash").unwrap();
    let recover = tape.rows.iter().find(|row| row.what == "recover").unwrap();
    assert!(sent.seq < crash.seq && crash.seq < recover.seq && recover.seq < delivered.seq);
    for field in [
        "message_id",
        "message",
        "send_tick",
        "deliver_tick",
        "from_incarnation",
    ] {
        assert_eq!(sent.value(field).unwrap(), delivered.value(field).unwrap());
    }
    assert_eq!(
        sent.value("desire_id").unwrap(),
        delivered.value("parent_desire_id").unwrap()
    );
    assert_eq!(delivered.get::<NodeId>("from").unwrap(), NodeId(0));
    assert_eq!(delivered.get::<NodeId>("to").unwrap(), NodeId(1));
    assert_eq!(
        delivered.get::<Incarnation>("from_incarnation").unwrap(),
        Incarnation(0)
    );
    assert_eq!(
        delivered.get::<Incarnation>("to_incarnation").unwrap(),
        Incarnation(1)
    );
    assert_eq!(
        delivered.get::<Incarnation>("incarnation").unwrap(),
        Incarnation(1)
    );
    assert_eq!(
        desires(&tape, delivered.get("input_id").unwrap()),
        vec![
            save(append(1, "old-envelope")),
            send(0, append_response(1, 0)),
        ]
    );
    assert_eq!(evidence(&tape).grants.len(), 2);
}

#[test]
fn original_leader_drives_real_relearning_and_a_second_replacement_accumulates_saves() {
    let tape = capture("raft-relearning");
    let claims: Vec<_> = tape
        .rows
        .iter()
        .filter(|row| {
            row.what == "result"
                && row.why == "commit"
                && row.get::<NodeId>("node").unwrap() == NodeId(1)
        })
        .map(|row| {
            (
                row.get::<Incarnation>("incarnation").unwrap(),
                row.get::<Slot>("slot").unwrap(),
                row.get::<String>("classification").unwrap(),
                row.value("entry").unwrap(),
            )
        })
        .collect();
    assert_eq!(
        claims,
        vec![
            (
                Incarnation(0),
                Slot(0),
                "first_claim".into(),
                json!("alpha")
            ),
            (Incarnation(1), Slot(0), "relearning".into(), json!("alpha")),
            (Incarnation(1), Slot(1), "first_claim".into(), json!("beta")),
            (Incarnation(2), Slot(0), "relearning".into(), json!("alpha")),
            (Incarnation(2), Slot(1), "relearning".into(), json!("beta")),
        ]
    );
    assert!(
        !tape
            .rows
            .iter()
            .any(|row| row.what == "crash" && row.get::<NodeId>("node").unwrap() == NodeId(0))
    );
    assert_eq!(tape.projection.incarnations[&NodeId(0)], Incarnation(0));
    let recoveries: Vec<_> = tape
        .rows
        .iter()
        .filter(|row| row.what == "recover")
        .collect();
    let first = vec![term(1), clear(1), voted(1, 0), append(1, "alpha")];
    let mut second = first.clone();
    second.push(append(1, "beta"));
    for (row, records) in recoveries.iter().zip([&first, &second]) {
        assert_eq!(row.get::<usize>("save_count").unwrap(), records.len());
        assert_eq!(
            row.get::<String>("save_prefix_sha256").unwrap(),
            tape::save_prefix_hash(records)
        );
    }
    assert_eq!(recoveries.len(), 2);
    assert_eq!(tape.projection.persistent[&NodeId(1)], second);
    let first_relearn = peer_input(&tape, 1, 0, 1, "append_entries", 1);
    let Input::Message { envelope, .. } = &tape.projection.inputs[&first_relearn] else {
        unreachable!()
    };
    assert_eq!(
        envelope.payload,
        json!({"type":"append_entries","term":1,"leader_id":0,
        "prev_log_index":0,"prev_log_term":1,"entries":[[1,"beta"]],"leader_commit":0})
    );
    assert_eq!(
        desires(&tape, first_relearn),
        vec![
            save(append(1, "beta")),
            Desire::Commit {
                slot: Slot(0),
                entry: json!("alpha")
            },
            send(0, append_response(1, 1)),
        ]
    );
    let relearn = peer_input(&tape, 1, 0, 1, "append_entries", 2);
    let Input::Message { envelope, .. } = &tape.projection.inputs[&relearn] else {
        unreachable!()
    };
    assert_eq!(envelope.payload, heartbeat(1, 0, 1, json!(1), 1));
    assert_eq!(
        desires(&tape, relearn),
        vec![
            Desire::Commit {
                slot: Slot(0),
                entry: json!("alpha")
            },
            Desire::Commit {
                slot: Slot(1),
                entry: json!("beta")
            },
            send(0, append_response(1, 1)),
        ]
    );
    for claims in tape.projection.chosen.values() {
        assert_eq!(claims.len(), 2);
        assert_eq!(claims[&Slot(0)], "alpha");
        assert_eq!(claims[&Slot(1)], "beta");
    }
    let mut prefix = Projection::default();
    for row in &tape.rows {
        let relearning = row.what == "result"
            && row.why == "commit"
            && row.get::<String>("classification").unwrap() == "relearning";
        let slots = relearning.then(|| {
            prefix
                .chosen
                .values()
                .flat_map(|log| log.keys().copied())
                .collect::<std::collections::BTreeSet<_>>()
        });
        prefix.apply(row).unwrap();
        if let Some(slots) = slots {
            assert_eq!(
                slots,
                prefix
                    .chosen
                    .values()
                    .flat_map(|log| log.keys().copied())
                    .collect::<std::collections::BTreeSet<_>>()
            );
        }
    }
    assert_eq!(evidence(&tape).grants.len(), 2);
}

#[test]
fn tiny_sweep_covers_every_baseline_answer_and_completed_effect_boundary() {
    let baseline_sim = replacement_raft::sweep_case(None, Box::new(io::sink())).unwrap();
    assert_eq!(
        baseline_sim.tick(),
        replacement_raft::SWEEP_BASELINE_HORIZON
    );
    let baseline = source(&baseline_sim);
    evidence(&baseline);
    let mut inventory = Vec::new();
    retain(
        "raft-sweep/baseline",
        &baseline,
        json!({"honest_replay":"passes","vote":"established"}),
    );
    for answer in baseline.projection.answers.values() {
        assert!(answer.closed);
        assert_eq!(
            baseline
                .rows
                .iter()
                .filter(|row| {
                    row.what == "result" && row.fields["parent_input_id"] == json!(answer.input_id)
                })
                .count(),
            answer.desires.len()
        );
        for completed in 0..=answer.desires.len() {
            let sim = replacement_raft::sweep_case(
                Some((answer.node, answer.input_id, completed)),
                Box::new(io::sink()),
            )
            .unwrap();
            assert_eq!(sim.tick(), replacement_raft::SWEEP_CONTINUATION_HORIZON);
            sim.check_projection().unwrap();
            let tape = source(&sim);
            let first_result = baseline
                .rows
                .iter()
                .position(|row| {
                    row.what == "dispatch"
                        && row.get::<InputId>("input_id").unwrap() == answer.input_id
                })
                .unwrap();
            let before = Projection::from_rows(&baseline.rows[..first_result]).unwrap();
            let normalize = |rows: &[Event]| {
                rows.iter()
                    .filter(|row| row.what != "arm_crash")
                    .map(|row| {
                        let mut row = row.clone();
                        row.seq = 0;
                        row
                    })
                    .collect::<Vec<_>>()
            };
            let baseline_boundary = if completed == 0 {
                baseline
                    .rows
                    .iter()
                    .position(|row| {
                        row.what == "close"
                            && row.get::<InputId>("input_id").unwrap() == answer.input_id
                    })
                    .unwrap()
                    + 1
            } else {
                baseline
                    .rows
                    .iter()
                    .enumerate()
                    .filter(|(_, row)| {
                        row.what == "result"
                            && row.get::<InputId>("parent_input_id").unwrap() == answer.input_id
                    })
                    .nth(completed - 1)
                    .unwrap()
                    .0
                    + 1
            };
            let crash = tape
                .rows
                .iter()
                .position(|row| row.what == "crash")
                .unwrap();
            assert_eq!(
                normalize(&tape.rows[..crash]),
                normalize(&baseline.rows[..baseline_boundary])
            );
            let again = replacement_raft::sweep_case(
                Some((answer.node, answer.input_id, completed)),
                Box::new(io::sink()),
            )
            .unwrap();
            assert_eq!(
                quorum::tape::encode(sim.rows()),
                quorum::tape::encode(again.rows())
            );
            cut_evidence(
                &tape,
                completed,
                &before.persistent[&answer.node],
                answer
                    .desires
                    .iter()
                    .map(|(_, desire)| desire.clone())
                    .collect(),
            );
            evidence(&tape);
            for &node in baseline.projection.nodes.keys() {
                assert_eq!(
                    tape.projection.lifetimes[&node].len(),
                    if node == answer.node { 2 } else { 1 }
                );
                assert!(!tape.projection.nodes[&node]);
            }
            let case = json!({
                "node":answer.node,"input_id":answer.input_id,"completed_results":completed,
                "answer_length":answer.desires.len(),"baseline_boundary_line":baseline_boundary,
                "crash_line":crash + 1,"surviving_records":tape.rows[crash + 1..].iter()
                    .find(|row| row.what == "recover").unwrap().fields["save_count"],
                "precut_equal":true,"captures_identical":true,
                "prefixes":tape.rows.len()+1,"source_sha256":tape.sha256,
                "honest_replay":"passes","vote":"established",
                "never_crashed_lifetimes_preserved":true
            });
            retain(
                &format!(
                    "raft-sweep/node-{}-input-{}-k-{completed}",
                    answer.node.0, answer.input_id.0
                ),
                &tape,
                case.clone(),
            );
            inventory.push(case);
        }
    }
    assert_eq!(
        inventory.len(),
        baseline
            .projection
            .answers
            .values()
            .map(|answer| answer.desires.len() + 1)
            .sum::<usize>()
    );
    fs::write(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target/replacement-evidence/raft-sweep/inventory.json"),
        serde_json::to_vec_pretty(&json!({
            "baseline_sha256":baseline.sha256,
            "baseline_horizon":replacement_raft::SWEEP_BASELINE_HORIZON,
            "continuation_horizon":replacement_raft::SWEEP_CONTINUATION_HORIZON,
            "cases":inventory
        }))
        .unwrap(),
    )
    .unwrap();
}

struct BorrowedLeader(Box<dyn Node>);
impl Node for BorrowedLeader {
    fn receive(&mut self, ctx: &mut Context, input: &Input) {
        if let Input::Client { payload, .. } = input
            && payload["type"] == "propose"
        {
            // Deliberately wrong: the real predecessor was a leader, but that
            // volatile fact was never saved. Literal follower behavior is empty.
            ctx.save(append(1, payload["value"].as_str().unwrap()));
            for to in [NodeId(1), NodeId(2)] {
                ctx.send(to, json!({"type":"append_entries","term":1,"leader_id":0,
                    "prev_log_index":-1,"prev_log_term":null,"entries":[[1,payload["value"]]],"leader_commit":-1}));
            }
        } else {
            self.0.receive(ctx, input);
        }
    }
}

#[test]
fn retained_volatile_role_is_a_literal_failure_and_honest_replay_diverges() {
    let mut sim = quorum::Simulator::new(
        replacement_raft::header("raft-volatile-leader").unwrap(),
        Box::new(io::sink()),
        |spec, records| {
            let node = scenarios::factory(spec, records)?;
            if spec.node == NodeId(0) && !records.is_empty() {
                Ok(Box::new(BorrowedLeader(node)) as Box<dyn Node>)
            } else {
                Ok(node)
            }
        },
    )
    .unwrap();
    sim.spawn_all().unwrap();
    assert!(sim.run(15).unwrap());
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    let probe = sim.next_input_id();
    sim.client_message(NodeId(0), propose(json!("after-replacement")))
        .unwrap();
    sim.finalize("horizon").unwrap();
    let tape = source(&sim);
    assert_eq!(
        desires(&tape, probe),
        vec![
            save(append(1, "after-replacement")),
            send(
                1,
                json!({"type":"append_entries","term":1,"leader_id":0,"prev_log_index":-1,"prev_log_term":null,"entries":[[1,"after-replacement"]],"leader_commit":-1})
            ),
            send(
                2,
                json!({"type":"append_entries","term":1,"leader_id":0,"prev_log_index":-1,"prev_log_term":null,"entries":[[1,"after-replacement"]],"leader_commit":-1})
            ),
        ]
    );
    let error = replay::replay(&tape, Mode::Strict, scenarios::factory).unwrap_err();
    assert!(
        error.contains(&format!(
            "protocol divergence at input {}, desire 0",
            probe.0
        )),
        "{error}"
    );
    // The independent vote predicate does not pretend to judge leader roles.
    assert_eq!(vote::verify(&tape).unwrap().grants.len(), 2);
    retain(
        "raft-controls/borrowed-leader",
        &tape,
        json!({
            "probe_input":probe,"honest_replay":"diverges","replay_error":error,
            "vote":"established","literal_wrong_answer_observed":true
        }),
    );
}

#[test]
fn omitting_a_fulfilled_vote_is_rejected_by_the_independent_vote_predicate() {
    let mut sim = quorum::Simulator::new(
        replacement_raft::header("raft-election-cut-2").unwrap(),
        Box::new(io::sink()),
        |spec, records| {
            if spec.node == NodeId(0) && !records.is_empty() {
                let omitted: Vec<_> = records
                    .iter()
                    .filter(|record| record["record"] != "voted_for")
                    .cloned()
                    .collect();
                scenarios::factory(spec, &omitted)
            } else {
                scenarios::factory(spec, records)
            }
        },
    )
    .unwrap();
    sim.spawn_all().unwrap();
    for (from, to) in [(0, 1), (0, 2), (1, 2)] {
        sim.partition(NodeId(from), NodeId(to), 100).unwrap();
    }
    assert!(sim.run(1).unwrap());
    sim.arm_crash(NodeId(0), sim.next_input_id(), 2).unwrap();
    assert!(sim.run(2).unwrap());
    sim.recover(NodeId(0)).unwrap();
    assert!(sim.run(4).unwrap());
    sim.finalize("horizon").unwrap();
    let tape = source(&sim);
    let probe = peer_input(&tape, 0, 1, 1, "request_vote", 1);
    assert_eq!(
        desires(&tape, probe),
        vec![save(voted(1, 1)), send(1, vote_response(1, true))]
    );
    let vote_error = vote::verify(&tape).unwrap_err();
    assert!(vote_error.contains("second candidate in the same term"));
    let replay_error = replay::replay(&tape, Mode::Strict, scenarios::factory).unwrap_err();
    assert!(replay_error.contains("protocol divergence"));
    retain(
        "raft-controls/omitted-vote",
        &tape,
        json!({
            "probe_input":probe,"honest_replay":"diverges","replay_error":replay_error,
            "vote":"violates","vote_error":vote_error,"literal_wrong_answer_observed":true
        }),
    );
}

#[test]
fn future_saves_and_since_previous_recovery_saves_are_both_wrong_memories() {
    let tape = capture("raft-relearning");
    let future = tape.projection.persistent[&NodeId(1)].clone();
    let probe = peer_input(&tape, 1, 0, 1, "append_entries", 1);
    assert_eq!(desires(&tape, probe)[0], save(append(1, "beta")));
    let error = replay::replay(&tape, Mode::Strict, |spec, records| {
        scenarios::factory(
            spec,
            if spec.node == NodeId(1) && records.len() == 4 {
                &future
            } else {
                records
            },
        )
    })
    .unwrap_err();
    assert!(
        error.contains(&format!(
            "protocol divergence at input {}, desire 0",
            probe.0
        )),
        "{error}"
    );
    let future_error = error;
    let error = replay::replay(&tape, Mode::Strict, |spec, records| {
        scenarios::factory(
            spec,
            if spec.node == NodeId(1) && records.len() == 5 {
                &records[4..]
            } else {
                records
            },
        )
    })
    .unwrap_err();
    assert!(
        error.contains("reconstruction diverges from the recorded outcome"),
        "{error}"
    );
    evidence(&tape);
    retain(
        "raft-controls/future-and-partial-prefix",
        &tape,
        json!({
            "probe_input":probe,"honest_replay":"passes","vote":"established",
            "future_save_replay_error":future_error,"since_previous_recovery_error":error
        }),
    );
}

#[test]
fn unfulfilled_vote_and_append_cannot_be_borrowed_and_saved_append_cannot_be_omitted() {
    for (name, record_count, added, remove_last, kind, from, term, incarnation) in [
        (
            "raft-election-cut-1",
            1,
            Some(voted(1, 0)),
            false,
            "request_vote",
            1,
            1,
            1,
        ),
        (
            "raft-higher-term-cut-1",
            3,
            Some(voted(2, 0)),
            false,
            "request_vote",
            2,
            2,
            2,
        ),
        (
            "raft-log-cut-1",
            6,
            Some(append(2, "new")),
            false,
            "append_entries",
            1,
            2,
            2,
        ),
        ("raft-log-cut-2", 7, None, true, "append_entries", 1, 2, 2),
    ] {
        let tape = capture(name);
        let probe = peer_input(&tape, 0, from, term, kind, incarnation);
        let error = replay::replay(&tape, Mode::Strict, |spec, records| {
            if spec.node == NodeId(0) && records.len() == record_count {
                let mut wrong = records.to_vec();
                if let Some(record) = &added {
                    wrong.push(record.clone());
                }
                if remove_last {
                    wrong.pop();
                }
                scenarios::factory(spec, &wrong)
            } else {
                scenarios::factory(spec, records)
            }
        })
        .unwrap_err();
        assert!(
            error.contains(&format!(
                "protocol divergence at input {}, desire 0",
                probe.0
            )),
            "{name}: {error}"
        );
        evidence(&tape);
    }
}
