use quorum::multi_paxos::propose;
use quorum::paxos_account::examine;
use quorum::projection::{Projection, Tape};
use quorum::replacement_paxos::{self, SCENARIOS};
use quorum::replay::{self, Mode};
use quorum::tape::{self, Event, NodeSpec};
use quorum::{
    Context, CrashArm, Desire, DesireId, Incarnation, Input, InputId, Node, NodeId, Simulator,
    Slot, scenarios,
};
use serde_json::{Value, json};
use std::{fs, io, path::Path};

fn source(sim: &Simulator) -> Tape {
    Tape::read(&tape::encode(sim.rows())).unwrap()
}
fn capture(name: &str) -> Tape {
    let sim = replacement_paxos::capture(name, Box::new(io::sink())).unwrap();
    sim.check_projection().unwrap();
    source(&sim)
}
fn desires(tape: &Tape, input: InputId) -> Vec<Desire> {
    tape.projection.answers[&input]
        .desires
        .iter()
        .map(|(_, desire)| desire.clone())
        .collect()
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
fn promised(ballot: [u64; 2]) -> Value {
    json!({"record":"promised","from_slot":0,"ballot":ballot})
}
fn accepted(ballot: [u64; 2], slot: u64, value: &str) -> Value {
    json!({"record":"accepted","ballot":ballot,"slot":slot,"value":value})
}
fn reservation(round: u64) -> Value {
    json!({"record":"campaign_reserved","ballot":[round,0]})
}
fn promise(ballot: [u64; 2], accepted: Value) -> Value {
    json!({"type":"promise","ballot":ballot,"from_slot":0,"accepted":accepted})
}
fn nack(rejected: [u64; 2], watermark: [u64; 2]) -> Value {
    json!({"type":"nack","rejected_ballot":rejected,"promised_ballot":watermark})
}
fn prepare(round: u64) -> Value {
    json!({"type":"prepare","ballot":[round,0],"from_slot":0})
}
fn campaign(round: u64) -> Vec<Desire> {
    let mut answer = vec![save(reservation(round))];
    answer.extend((1..=3).map(|to| send(to, prepare(round))));
    answer
}
fn input(
    tape: &Tape,
    to: i32,
    from: i32,
    kind: &str,
    ballot: [u64; 2],
    incarnation: u64,
) -> InputId {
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
                && envelope.payload["ballot"] == json!(ballot)
                && tape.projection.answers[&id].incarnation == Incarnation(incarnation))
            .then_some(id)
        })
        .unwrap()
}
fn first_tick(tape: &Tape, node: i32, incarnation: u64) -> InputId {
    tape.projection
        .inputs
        .iter()
        .find_map(|(&id, input)| {
            (matches!(input, Input::Tick { to, .. } if *to == NodeId(node))
                && tape.projection.answers[&id].incarnation == Incarnation(incarnation))
            .then_some(id)
        })
        .unwrap()
}
fn checked(tape: &Tape) -> Value {
    // One incremental projection validates every complete-row prefix, including
    // interrupted drains and open attempts, without quadratic reparsing.
    let mut prefix = Projection::default();
    for row in &tape.rows {
        prefix.apply(row).unwrap();
    }
    assert!(prefix.finalized);
    assert!(prefix.crash_arm.is_none());
    let replay = replay::replay(tape, Mode::Strict, scenarios::factory).unwrap();
    assert_eq!(replay.uncertified_answers, 0);
    let report = examine(&tape::encode(&tape.rows));
    assert!(report["world"]["error"].is_null(), "{report}");
    assert_eq!(report["world"]["valid_rows"], tape.rows.len());
    assert_eq!(report["account_version"], "multi-paxos-account/2");
    assert_eq!(
        report["protocol_contract"],
        "replacement-without-borrowed-memory/1"
    );
    assert!(
        report["obligations"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["verdict"] != "violated"),
        "{}",
        report["obligations"]
    );
    for claim in report["claims"].as_array().unwrap() {
        assert_eq!(claim["local_basis"]["verdict"], "established", "{claim}");
        assert_eq!(
            claim["transitive_support"]["verdict"], "established",
            "{claim}"
        );
    }
    report
}
fn cut_evidence(tape: &Tape, completed: usize, before: &[Value], expected: Vec<Desire>) -> InputId {
    let index = tape
        .rows
        .iter()
        .position(|row| row.what == "crash" && row.fields["cut"] != Value::Null)
        .unwrap();
    let crash = &tape.rows[index];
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
        assert!(
            !tape
                .rows
                .iter()
                .any(|row| matches!(row.what.as_str(), "attempt" | "result")
                    && row.get::<DesireId>("desire_id").unwrap() == *id)
        );
    }
    let result_ids: Vec<_> = tape
        .rows
        .iter()
        .filter(|row| {
            row.what == "result" && row.get::<InputId>("parent_input_id").unwrap() == arm.input_id
        })
        .map(|row| row.get::<DesireId>("desire_id").unwrap())
        .collect();
    assert_eq!(
        result_ids,
        answer.desires[..completed]
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>()
    );
    let mut records = before.to_vec();
    records.extend(expected[..completed].iter().filter_map(|d| match d {
        Desire::Save { record } => Some(record.clone()),
        _ => None,
    }));
    let prior = Projection::from_rows(&tape.rows[..index]).unwrap();
    if completed < expected.len() {
        assert_eq!(prior.tail(), "interrupted_drain");
    } else {
        assert!(prior.account().active_input.is_none());
    }
    let after = Projection::from_rows(&tape.rows[..=index]).unwrap();
    assert_eq!(after.persistent[&arm.node], records);
    assert!(after.account().active_input.is_none());
    assert_eq!(after.account().due_messages, prior.account().due_messages);
    assert_eq!(
        after.account().due_ticks,
        prior
            .account()
            .due_ticks
            .into_iter()
            .filter(|node| *node != arm.node)
            .collect::<Vec<_>>()
    );
    let recovery = tape.rows[index + 1..]
        .iter()
        .find(|row| row.what == "recover" && row.fields["node"] == json!(arm.node))
        .unwrap();
    assert_eq!(recovery.get::<usize>("save_count").unwrap(), records.len());
    assert_eq!(
        recovery.fields["save_prefix_sha256"],
        tape::save_prefix_hash(&records)
    );
    arm.input_id
}

fn same_precut(tape: &Tape, complete: &Tape) {
    let crash = tape
        .rows
        .iter()
        .position(|row| row.what == "crash" && row.fields["cut"] != Value::Null)
        .unwrap();
    let arm: CrashArm = tape.rows[crash].get("cut").unwrap();
    let boundary = if arm.completed_results == 0 {
        complete
            .rows
            .iter()
            .position(|row| {
                row.what == "close" && row.get::<InputId>("input_id").unwrap() == arm.input_id
            })
            .unwrap()
            + 1
    } else {
        complete
            .rows
            .iter()
            .enumerate()
            .filter(|(_, row)| {
                row.what == "result"
                    && row.get::<InputId>("parent_input_id").unwrap() == arm.input_id
            })
            .nth(arm.completed_results - 1)
            .unwrap()
            .0
            + 1
    };
    let family = |rows: &[Event]| {
        normalized(rows)
            .into_iter()
            .map(|mut row| {
                if row.what == "header" {
                    row.fields.insert("scenario".into(), json!("same-family"));
                }
                row
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        family(&tape.rows[..crash]),
        family(&complete.rows[..boundary])
    );
}

#[test]
fn native_captures_are_deterministic_prefix_interpretable_replayable_and_accounted() {
    for &name in SCENARIOS {
        let tape = capture(name);
        assert_eq!(tape.projection.header.as_ref().unwrap().schema, 2);
        assert_eq!(
            tape::encode(&tape.rows),
            tape::encode(&capture(name).rows),
            "{name}"
        );
        checked(&tape);
    }
}

#[test]
fn promise_cuts_distinguish_empty_from_fulfilled_promise_without_reply() {
    let complete = capture("paxos-promise-cut-2");
    for completed in 0..=2 {
        let tape = capture(&format!("paxos-promise-cut-{completed}"));
        same_precut(&tape, &complete);
        cut_evidence(
            &tape,
            completed,
            &[],
            vec![save(promised([2, 0])), send(0, promise([2, 0], json!([])))],
        );
        let low = input(&tape, 3, 4, "prepare", [1, 4], 1);
        let expected = if completed == 0 {
            vec![save(promised([1, 4])), send(4, promise([1, 4], json!([])))]
        } else {
            vec![send(4, nack([1, 4], [2, 0]))]
        };
        assert_eq!(desires(&tape, low), expected);
        let high = input(&tape, 3, 5, "prepare", [3, 5], 1);
        assert_eq!(
            desires(&tape, high),
            vec![save(promised([3, 5])), send(5, promise([3, 5], json!([])))]
        );
        checked(&tape);
    }
}

#[test]
fn accept_cuts_keep_both_saves_separate_from_the_accepted_reply() {
    let complete = capture("paxos-accept-cut-3");
    for completed in 0..=3 {
        let tape = capture(&format!("paxos-accept-cut-{completed}"));
        same_precut(&tape, &complete);
        cut_evidence(
            &tape,
            completed,
            &[],
            vec![
                save(promised([2, 0])),
                save(accepted([2, 0], 0, "alpha")),
                send(
                    0,
                    json!({"type":"accepted","ballot":[2,0],"slot":0,"value":"alpha"}),
                ),
            ],
        );
        // Incarnation 1 receives the original Accept; incarnation 2 probes its
        // precise fulfilled prefix. A full predecessor and K2 agree on alpha.
        let low = input(&tape, 3, 4, "prepare", [1, 4], 2);
        assert_eq!(
            desires(&tape, low),
            if completed == 0 {
                vec![save(promised([1, 4])), send(4, promise([1, 4], json!([])))]
            } else {
                vec![send(4, nack([1, 4], [2, 0]))]
            }
        );
        let high = input(&tape, 3, 5, "prepare", [3, 5], 2);
        let suffix = if completed >= 2 {
            json!([{"slot":0,"ballot":[2,0],"value":"alpha"}])
        } else {
            json!([])
        };
        assert_eq!(
            desires(&tape, high),
            vec![save(promised([3, 5])), send(5, promise([3, 5], suffix))]
        );
        let report = checked(&tape);
        assert_eq!(report["choices"].as_array().unwrap().len(), 1);
        assert_eq!(report["choices"][0]["value"], "alpha");
    }
}

#[test]
fn every_reservation_cut_burns_only_fulfilled_identity_and_never_borrows_the_client() {
    let complete = capture("paxos-reservation-cut-4");
    for completed in 0..=4 {
        let tape = capture(&format!("paxos-reservation-cut-{completed}"));
        same_precut(&tape, &complete);
        cut_evidence(&tape, completed, &[], campaign(2));
        let successor = first_tick(&tape, 0, 1);
        assert_eq!(
            desires(&tape, successor),
            campaign(if completed == 0 { 2 } else { 3 })
        );
        let escaped: Vec<_> = tape
            .rows
            .iter()
            .filter(|row| {
                row.what == "result"
                    && row.why == "send"
                    && row.fields["node"] == 0
                    && row.fields["incarnation"] == 0
                    && row.fields["message"]["type"] == "prepare"
            })
            .collect();
        assert_eq!(escaped.len(), completed.saturating_sub(1));
        let report = checked(&tape);
        assert_eq!(report["choices"].as_array().unwrap().len(), 1);
        assert_eq!(report["choices"][0]["value"], "successor-only");
        assert!(!tape.rows.iter().any(|row| row.what == "result"
            && row.why == "send"
            && row.fields["message"]["type"] == "accept"
            && row.fields["message"]["value"] == "predecessor-only"));
    }
}

fn equivalent(input: &Input) -> Value {
    match input {
        Input::Tick { to, .. } => json!({"kind":"tick","to":to}),
        Input::Client { to, payload, .. } => {
            json!({"kind":"client","to":to,"from":-1,"payload":payload})
        }
        Input::Message { envelope, .. } => {
            json!({"kind":"message","to":envelope.to,"from":envelope.from,"payload":envelope.payload})
        }
    }
}
#[test]
fn equal_saves_with_different_live_campaigns_cross_actual_replacement_before_comparison() {
    let ready = capture("paxos-volatile-ready");
    let waiting = capture("paxos-volatile-waiting");
    let predecessor_client = |tape: &Tape| {
        tape.projection.inputs.iter().find_map(|(&id, input)| {
        (matches!(input, Input::Client { to, payload, .. } if *to == NodeId(0) && payload["value"] == "predecessor-only")).then_some(id)
    }).unwrap()
    };
    assert_eq!(
        desires(&ready, predecessor_client(&ready)),
        (1..=3)
            .map(|to| send(
                to,
                json!({"type":"accept","ballot":[2,0],"slot":0,"value":"predecessor-only"})
            ))
            .collect::<Vec<_>>()
    );
    assert!(desires(&waiting, predecessor_client(&waiting)).is_empty());
    let recover_prefix = |tape: &Tape| {
        let index = tape
            .rows
            .iter()
            .position(|row| row.what == "recover" && row.fields["node"] == 0)
            .unwrap();
        Projection::from_rows(&tape.rows[..=index])
            .unwrap()
            .persistent[&NodeId(0)]
            .clone()
    };
    assert_eq!(recover_prefix(&ready), vec![reservation(2)]);
    assert_eq!(recover_prefix(&ready), recover_prefix(&waiting));
    let post = |tape: &Tape| {
        tape.projection
            .answers
            .values()
            .filter(|a| a.node == NodeId(0) && a.incarnation == Incarnation(1))
            .map(|a| {
                (
                    equivalent(&tape.projection.inputs[&a.input_id]),
                    desires(tape, a.input_id),
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(post(&ready), post(&waiting));
    assert_eq!(
        post(&ready),
        vec![
            (
                json!({"kind":"client","to":0,"from":-1,"payload":propose(json!("successor-only"))}),
                vec![]
            ),
            (json!({"kind":"tick","to":0}), campaign(3))
        ]
    );
    checked(&ready);
    checked(&waiting);
}

#[test]
fn old_self_chosen_reteaches_the_successor_without_another_choice_or_progress_event() {
    let tape = capture("paxos-relearning");
    let send_index = tape
        .rows
        .iter()
        .position(|row| {
            row.what == "result"
                && row.why == "send"
                && row.fields["node"] == 0
                && row.fields["to"] == 0
                && row.fields["message"]["type"] == "chosen"
        })
        .unwrap();
    let sent = &tape.rows[send_index];
    let dispatched = tape
        .rows
        .iter()
        .find(|row| {
            row.what == "dispatch"
                && row.why == "message"
                && row.fields["message_id"] == sent.fields["message_id"]
        })
        .unwrap();
    for key in [
        "message_id",
        "parent_desire_id",
        "from",
        "to",
        "message",
        "from_incarnation",
    ] {
        // Send result calls the sender node; envelopes call it from.
        if key == "from" {
            assert_eq!(dispatched.fields[key], sent.fields["node"]);
        } else if key == "from_incarnation" {
            assert_eq!(dispatched.fields[key], sent.fields["incarnation"]);
        } else if key == "parent_desire_id" {
            assert_eq!(dispatched.fields[key], sent.fields["desire_id"]);
        } else {
            assert_eq!(dispatched.fields[key], sent.fields[key]);
        }
    }
    assert_eq!(dispatched.fields["from_incarnation"], 0);
    assert_eq!(dispatched.fields["to_incarnation"], 1);
    let probe: InputId = dispatched.get("input_id").unwrap();
    assert_eq!(
        desires(&tape, probe),
        vec![Desire::Commit {
            slot: Slot(0),
            entry: json!("alpha")
        }]
    );
    let results: Vec<_> = tape
        .rows
        .iter()
        .filter(|row| row.what == "result" && row.why == "commit" && row.fields["node"] == 0)
        .collect();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].fields["classification"], "first_claim");
    assert_eq!(results[1].fields["classification"], "relearning");
    assert!(results[0].seq < sent.seq && sent.seq < dispatched.seq);
    let before = Projection::from_rows(&tape.rows[..=send_index]).unwrap();
    assert_eq!(
        before.chosen[&NodeId(0)],
        tape.projection.chosen[&NodeId(0)]
    );
    assert_eq!(
        tape.projection
            .chosen
            .values()
            .flat_map(|slots| slots.keys())
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        1
    );
    let report = checked(&tape);
    assert_eq!(report["choices"].as_array().unwrap().len(), 1);
    let claims: Vec<_> = report["claims"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|claim| claim["node"] == 0 && claim["kind"] == "commit")
        .collect();
    assert_eq!(claims.len(), 2);
    assert_eq!(claims[0]["incarnation"], 0);
    assert_eq!(claims[1]["incarnation"], 1);
    let testimony_line = json!(dispatched.seq + 1);
    assert!(
        claims[1]["local_basis"]["support"]
            .as_array()
            .unwrap()
            .contains(&testimony_line)
    );
    assert!(
        claims[1]["transitive_support"]["support"]
            .as_array()
            .unwrap()
            .iter()
            .any(|line| line.as_u64().unwrap() < sent.seq + 1)
    );
}

#[test]
fn activation_is_first_tick_only_and_maximum_identity_has_exact_failure_edges() {
    for name in [
        "paxos-first-tick",
        "paxos-initial-max",
        "paxos-unfulfilled-max",
    ] {
        let tape = capture(name);
        let round = if name == "paxos-first-tick" {
            2
        } else {
            u64::MAX
        };
        let incarnation = u64::from(name == "paxos-unfulfilled-max");
        if name == "paxos-unfulfilled-max" {
            cut_evidence(&tape, 0, &[], campaign(u64::MAX));
            assert!(!tape.rows.iter().any(|row| row.what == "result"
                && row.why == "send"
                && row.fields["node"] == 0
                && row.fields["incarnation"] == 0));
        }
        assert_eq!(
            desires(&tape, first_tick(&tape, 0, incarnation)),
            campaign(round)
        );
        for (&id, input) in &tape.projection.inputs {
            if input.to() == NodeId(0) && matches!(input, Input::Client { .. }) {
                assert!(desires(&tape, id).is_empty());
            }
            if matches!(input, Input::Tick { to, .. } if *to == NodeId(0))
                && tape.projection.answers[&id].incarnation == Incarnation(incarnation)
                && id != first_tick(&tape, 0, incarnation)
            {
                assert!(desires(&tape, id).is_empty());
            }
        }
        checked(&tape);
    }
    let disabled = capture("paxos-client-only");
    assert!(
        disabled
            .projection
            .answers
            .values()
            .all(|answer| answer.desires.is_empty())
    );
    assert!(disabled.projection.persistent.values().all(Vec::is_empty));
    assert!(
        !disabled
            .rows
            .iter()
            .any(|row| row.what == "dispatch" && row.why == "tick")
    );
    checked(&disabled);
    let burned = capture("paxos-burned-max");
    let mut maximum_answer = vec![save(reservation(u64::MAX))];
    maximum_answer.extend((0..=2).map(|to| send(to, prepare(u64::MAX))));
    cut_evidence(&burned, 1, &[], maximum_answer);
    let recoveries: Vec<_> = burned
        .rows
        .iter()
        .filter(|row| row.what == "recover" && row.fields["node"] == 0)
        .collect();
    assert_eq!(recoveries.len(), 2);
    for row in recoveries {
        assert_eq!(row.fields["outcome"], "failed");
        assert_eq!(row.fields["incarnation"], 0);
        assert_eq!(row.fields["previous_incarnation"], 0);
        assert!(row.fields["reason"].as_str().unwrap().contains("exhaust"));
        assert_eq!(row.fields["save_count"], 1);
    }
    assert!(burned.projection.nodes[&NodeId(0)]);
    assert_eq!(burned.projection.lifetimes[&NodeId(0)].len(), 1);
    assert!(
        !burned
            .rows
            .iter()
            .any(|row| row.what == "dispatch" && row.fields["to"] == 0 && row.when > 1)
    );
    assert!(burned.rows.iter().any(|row| row.what == "drop"
        && row.why == "message"
        && row.fields["to"] == 0
        && row.fields["message"]["type"] == "prepare"
        && row.fields["reason"] == "crashed_recipient"));
    assert_eq!(
        burned.projection.persistent[&NodeId(0)],
        vec![reservation(u64::MAX)]
    );
    checked(&burned);
    let remote = capture("paxos-remote-max");
    assert!(remote.projection.persistent[&NodeId(0)].contains(&promised([u64::MAX, 3])));
    let first = desires(&remote, first_tick(&remote, 0, 0));
    let second = desires(&remote, first_tick(&remote, 0, 1));
    assert_eq!(first[0], save(reservation(2)));
    assert_eq!(second[0], save(reservation(3)));
    assert_eq!(remote.projection.lifetimes[&NodeId(0)].len(), 2);
    checked(&remote);
}

#[test]
fn repeated_replacement_accumulates_the_whole_durable_suffix() {
    let tape = capture("paxos-repeated-replacement");
    let recoveries: Vec<_> = tape
        .rows
        .iter()
        .filter(|row| row.what == "recover" && row.fields["node"] == 3)
        .collect();
    assert_eq!(recoveries.len(), 2);
    assert_eq!(recoveries[0].fields["save_count"], 2);
    assert_eq!(recoveries[1].fields["save_count"], 3);
    assert_eq!(tape.projection.lifetimes[&NodeId(3)].len(), 3);
    let probe = input(&tape, 3, 5, "prepare", [3, 5], 2);
    assert_eq!(
        desires(&tape, probe),
        vec![
            save(promised([3, 5])),
            send(
                5,
                promise(
                    [3, 5],
                    json!([
                        {"slot":0,"ballot":[2,0],"value":"alpha"}, {"slot":1,"ballot":[2,0],"value":"beta"}
                    ])
                )
            )
        ]
    );
    checked(&tape);
}

fn normalized(rows: &[Event]) -> Vec<Event> {
    rows.iter()
        .filter(|row| row.what != "arm_crash")
        .map(|row| {
            let mut row = row.clone();
            row.seq = 0;
            row
        })
        .collect()
}
fn retain_sweep(directory: &Path, name: &str, tape: &Tape, metadata: &Value) {
    fs::write(
        directory.join(format!("{name}.jsonl")),
        tape::encode(&tape.rows),
    )
    .unwrap();
    fs::write(
        directory.join(format!("{name}.expect.json")),
        serde_json::to_vec_pretty(metadata).unwrap(),
    )
    .unwrap();
}
#[test]
fn bounded_inventory_covers_all_closed_baseline_inputs_through_each_completed_result() {
    let baseline_sim = replacement_paxos::sweep_case(None, Box::new(io::sink())).unwrap();
    assert_eq!(
        baseline_sim.tick(),
        replacement_paxos::SWEEP_BASELINE_HORIZON
    );
    let baseline = source(&baseline_sim);
    let original = checked(&baseline);
    let again = replacement_paxos::sweep_case(None, Box::new(io::sink())).unwrap();
    assert_eq!(
        tape::encode(baseline_sim.rows()),
        tape::encode(again.rows())
    );
    let directory =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("target/replacement-evidence/paxos-sweep");
    fs::create_dir_all(&directory).unwrap();
    retain_sweep(
        &directory,
        "baseline",
        &baseline,
        &json!({
            "source_sha256":baseline.sha256,"prefix_count":baseline.rows.len(),"captures_equal":true,
            "baseline_horizon":replacement_paxos::SWEEP_BASELINE_HORIZON,
            "continuation_horizon":replacement_paxos::SWEEP_CONTINUATION_HORIZON,
            "judgments":{"honest_replay":"passes","account":"established"}
        }),
    );
    let mut inventory = Vec::new();
    for answer in baseline.projection.answers.values() {
        assert!(answer.closed);
        let result_count = baseline
            .rows
            .iter()
            .filter(|row| {
                row.what == "result"
                    && row.get::<InputId>("parent_input_id").unwrap() == answer.input_id
            })
            .count();
        assert_eq!(result_count, answer.desires.len());
        for completed in 0..=result_count {
            let case = Some((answer.node, answer.input_id, completed));
            let sim = replacement_paxos::sweep_case(case, Box::new(io::sink())).unwrap();
            assert_eq!(sim.tick(), replacement_paxos::SWEEP_CONTINUATION_HORIZON);
            sim.check_projection().unwrap();
            let tape = source(&sim);
            let again = replacement_paxos::sweep_case(case, Box::new(io::sink())).unwrap();
            assert_eq!(tape::encode(sim.rows()), tape::encode(again.rows()));
            let boundary = if completed == 0 {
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
                normalized(&tape.rows[..crash]),
                normalized(&baseline.rows[..boundary])
            );
            let dispatch = baseline
                .rows
                .iter()
                .position(|row| {
                    row.what == "dispatch"
                        && row.get::<InputId>("input_id").unwrap() == answer.input_id
                })
                .unwrap();
            let before = Projection::from_rows(&baseline.rows[..dispatch]).unwrap();
            cut_evidence(
                &tape,
                completed,
                &before.persistent[&answer.node],
                answer.desires.iter().map(|(_, d)| d.clone()).collect(),
            );
            let report = checked(&tape);
            for &node in baseline.projection.nodes.keys() {
                assert_eq!(
                    tape.projection.lifetimes[&node].len(),
                    if node == answer.node { 2 } else { 1 }
                );
                assert!(!tape.projection.nodes[&node]);
                if node != answer.node {
                    let coverage = |report: &Value| {
                        report["coverage"]["nodes"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .find(|entry| entry["node"] == json!(node))
                            .unwrap()
                            .clone()
                    };
                    assert_eq!(coverage(&report), coverage(&original));
                    for obligation in report["obligations"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|p| p["subject"]["node"] == json!(node))
                    {
                        assert_ne!(obligation["verdict"], "indeterminate", "{obligation}");
                    }
                }
            }
            let name = format!(
                "node-{}-input-{}-k-{completed}",
                answer.node.0, answer.input_id.0
            );
            let metadata = json!({
                "node":answer.node,"input_id":answer.input_id,"completed_results":completed,
                "result_count":result_count,"source_sha256":tape.sha256,"prefix_count":tape.rows.len(),
                "baseline_boundary_rows":boundary,"crash_line":crash + 1,
                "pre_cut_equality":true,"captures_equal":true,"never_crashed_coverage":"preserved",
                "judgments":{"honest_replay":"passes","account":"established"}
            });
            retain_sweep(&directory, &name, &tape, &metadata);
            inventory.push(json!({"tape":format!("{name}.jsonl"),"expectation":format!("{name}.expect.json"),"metadata":metadata}));
        }
    }
    fs::write(
        directory.join("inventory.json"),
        serde_json::to_vec_pretty(&json!({
            "baseline_horizon":replacement_paxos::SWEEP_BASELINE_HORIZON,
            "continuation_horizon":replacement_paxos::SWEEP_CONTINUATION_HORIZON,
            "baseline_sha256":baseline.sha256,"cases":inventory
        }))
        .unwrap(),
    )
    .unwrap();
}

// Deliberately wrong, test-only factories. No production algorithm alias or
// scripted protocol node participates in any retained native scenario.
fn wrong_world(
    name: &str,
    factory: impl FnMut(&NodeSpec, &[Value]) -> quorum::Result<Box<dyn Node>> + 'static,
) -> Simulator {
    let mut sim = Simulator::new(
        replacement_paxos::header(name).unwrap(),
        Box::new(io::sink()),
        factory,
    )
    .unwrap();
    sim.spawn_all().unwrap();
    sim.crash(NodeId(4)).unwrap();
    sim.crash(NodeId(5)).unwrap();
    sim
}
fn arm_ready(sim: &mut Simulator, to: i32, kind: &str, completed: usize) {
    let offset = sim
        .pending()
        .iter()
        .filter(|e| e.deliver_tick <= sim.tick() + 1 && sim.live_incarnation(e.to).is_some())
        .position(|e| e.to == NodeId(to) && e.payload["type"] == kind)
        .unwrap();
    sim.arm_crash(
        NodeId(to),
        InputId(sim.next_input_id().0 + offset as u64),
        completed,
    )
    .unwrap();
}
fn expose(
    name: &str,
    tape: &Tape,
    probe: InputId,
    error: &str,
    report: &Value,
    expected: Vec<Desire>,
    mode: &str,
) {
    let directory =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("target/replacement-evidence/paxos-controls");
    fs::create_dir_all(&directory).unwrap();
    fs::write(
        directory.join(format!("{name}.jsonl")),
        tape::encode(&tape.rows),
    )
    .unwrap();
    fs::write(
        directory.join(format!("{name}.report.json")),
        serde_json::to_vec_pretty(report).unwrap(),
    )
    .unwrap();
    let dishonest_live = mode == "dishonest-live-honest-replay";
    fs::write(
        directory.join(format!("{name}.expect.json")),
        serde_json::to_vec_pretty(&json!({
            "control":name,"mode":mode,"post_recovery_input_id":probe,"expected_error":error,
            "source_sha256":tape.sha256,"prefix_count":tape.rows.len(),
            "judgments":{
                "honest_replay":if dishonest_live {"diverges"} else {"passes"},
                "account":if dishonest_live {"violates"} else {"established"},
                "wrong_replay":if dishonest_live {Value::Null} else {json!("diverges")}
            },
            "post_recovery_input":equivalent(&tape.projection.inputs[&probe]),
            "dispatch_line":tape.projection.input_lines[&probe],
            "literal_honest_answer":expected,"recorded_answer":desires(tape, probe)
        }))
        .unwrap(),
    )
    .unwrap();
}
fn reject_wrong(name: &str, tape: &Tape, probe: InputId, expected: Vec<Desire>) {
    assert_ne!(desires(tape, probe), expected);
    let report = examine(&tape::encode(&tape.rows));
    assert!(report["world"]["error"].is_null());
    assert!(
        report["obligations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["proposition"] == "acceptor_response" && p["verdict"] == "violated"),
        "{report}"
    );
    let actual = desires(tape, probe);
    let mismatch = actual
        .iter()
        .zip(&expected)
        .position(|(a, b)| a != b)
        .unwrap_or(actual.len().min(expected.len()));
    let error = replay::replay(tape, Mode::Strict, scenarios::factory).unwrap_err();
    assert!(
        error.contains(&format!(
            "protocol divergence at input {}, desire {mismatch}",
            probe.0
        )),
        "{error}"
    );
    expose(
        name,
        tape,
        probe,
        &error,
        &report,
        expected,
        "dishonest-live-honest-replay",
    );
}
#[test]
fn omitting_a_fulfilled_promise_is_independently_wrong_not_just_unreplayable() {
    let mut sim = wrong_world("paxos-promise-cut-1", |spec, records| {
        scenarios::factory(
            spec,
            if spec.node == NodeId(3) && !records.is_empty() {
                &[]
            } else {
                records
            },
        )
    });
    assert!(sim.run(1).unwrap());
    arm_ready(&mut sim, 3, "prepare", 1);
    assert!(sim.run(2).unwrap());
    sim.recover(NodeId(3)).unwrap();
    sim.recover(NodeId(4)).unwrap();
    assert!(sim.run(4).unwrap());
    sim.finalize("horizon").unwrap();
    let tape = source(&sim);
    let probe = input(&tape, 3, 4, "prepare", [1, 4], 1);
    reject_wrong(
        "omitted-fulfilled-promise",
        &tape,
        probe,
        vec![send(4, nack([1, 4], [2, 0]))],
    );
}
#[test]
fn borrowing_the_unfulfilled_acceptance_is_independently_wrong_and_replay_diverges() {
    let mut sim = wrong_world("paxos-accept-cut-1", |spec, records| {
        if spec.node == NodeId(3) && records == [promised([2, 0])] {
            let mut borrowed = records.to_vec();
            borrowed.push(accepted([2, 0], 0, "alpha"));
            scenarios::factory(spec, &borrowed)
        } else {
            scenarios::factory(spec, records)
        }
    });
    sim.crash(NodeId(3)).unwrap();
    sim.client_message(NodeId(0), propose(json!("alpha")))
        .unwrap();
    assert!(sim.run(3).unwrap());
    sim.recover(NodeId(3)).unwrap();
    arm_ready(&mut sim, 3, "accept", 1);
    assert!(sim.run(4).unwrap());
    sim.recover(NodeId(3)).unwrap();
    sim.recover(NodeId(5)).unwrap();
    assert!(sim.run(6).unwrap());
    sim.finalize("horizon").unwrap();
    let tape = source(&sim);
    let probe = input(&tape, 3, 5, "prepare", [3, 5], 2);
    reject_wrong(
        "borrowed-unsaved-acceptance",
        &tape,
        probe,
        vec![save(promised([3, 5])), send(5, promise([3, 5], json!([])))],
    );
    let report = examine(&tape::encode(&tape.rows));
    assert_eq!(report["choices"].as_array().unwrap().len(), 1);
    assert_eq!(report["choices"][0]["value"], "alpha");
}

#[test]
fn rolling_prefix_replay_excludes_future_and_since_last_recovery_only_memories() {
    let tape = capture("paxos-repeated-replacement");
    let report = checked(&tape);
    let future = tape.projection.persistent[&NodeId(3)].clone();
    let probe = tape
        .projection
        .inputs
        .iter()
        .find_map(|(&id, i)| {
            (matches!(i, Input::Message { envelope, .. } if envelope.to == NodeId(3)
            && envelope.payload["type"] == "accept" && envelope.payload["slot"] == 1)
                && tape.projection.answers[&id].incarnation == Incarnation(1))
            .then_some(id)
        })
        .unwrap();
    let error = replay::replay(&tape, Mode::Strict, |spec, records| {
        scenarios::factory(
            spec,
            if spec.node == NodeId(3) && records.len() == 2 {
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
    assert_eq!(desires(&tape, probe)[0], save(accepted([2, 0], 1, "beta")));
    expose(
        "future-save-leakage",
        &tape,
        probe,
        &error,
        &report,
        desires(&tape, probe),
        "honest-live-wrong-replay-final-saves",
    );
    let error = replay::replay(&tape, Mode::Strict, |spec, records| {
        scenarios::factory(
            spec,
            if spec.node == NodeId(3) && records.len() == 3 {
                &records[2..]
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
    let probe = input(&tape, 3, 5, "prepare", [3, 5], 2);
    expose(
        "since-last-recovery-only",
        &tape,
        probe,
        &error,
        &report,
        desires(&tape, probe),
        "honest-live-wrong-replay-since-last-recovery",
    );
}

struct BorrowedCampaign(Box<dyn Node>);
impl Node for BorrowedCampaign {
    fn receive(&mut self, ctx: &mut Context, input: &Input) {
        if let Input::Client { payload, .. } = input {
            // Deliberately wrong: predecessor readiness and next_slot are
            // volatile, not licensed by its reservation or accepted receipts.
            for to in 1..=3 {
                ctx.send(
                    NodeId(to),
                    json!({"type":"accept","ballot":[2,0],"slot":1,"value":payload["value"]}),
                );
            }
        } else {
            self.0.receive(ctx, input);
        }
    }
}

#[test]
fn borrowed_volatile_campaign_fails_the_literal_and_independent_phase_two_gate() {
    let mut sim = wrong_world("paxos-relearning", |spec, records| {
        let node = scenarios::factory(spec, records)?;
        if spec.node == NodeId(0) && !records.is_empty() {
            Ok(Box::new(BorrowedCampaign(node)) as Box<dyn Node>)
        } else {
            Ok(node)
        }
    });
    sim.client_message(NodeId(0), propose(json!("alpha")))
        .unwrap();
    assert!(sim.run(5).unwrap());
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    let probe = sim.next_input_id();
    sim.client_message(NodeId(0), propose(json!("beta")))
        .unwrap();
    sim.finalize("horizon").unwrap();
    let tape = source(&sim);
    assert_eq!(
        desires(&tape, probe),
        (1..=3)
            .map(|to| send(
                to,
                json!({"type":"accept","ballot":[2,0],"slot":1,"value":"beta"})
            ))
            .collect::<Vec<_>>()
    );
    let report = examine(&tape::encode(&tape.rows));
    assert!(report["world"]["error"].is_null());
    assert!(
        report["obligations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["proposition"] == "phase2_gate" && p["verdict"] == "violated"),
        "{report}"
    );
    assert_eq!(report["choices"].as_array().unwrap().len(), 1);
    assert_eq!(report["choices"][0]["value"], "alpha");
    for claim in report["claims"].as_array().unwrap() {
        assert_eq!(claim["local_basis"]["verdict"], "established", "{claim}");
        assert_eq!(
            claim["transitive_support"]["verdict"], "established",
            "{claim}"
        );
    }
    let error = replay::replay(&tape, Mode::Strict, scenarios::factory).unwrap_err();
    assert!(
        error.contains(&format!(
            "protocol divergence at input {}, desire 0",
            probe.0
        )),
        "{error}"
    );
    expose(
        "borrowed-volatile-campaign",
        &tape,
        probe,
        &error,
        &report,
        vec![],
        "dishonest-live-honest-replay",
    );
}
