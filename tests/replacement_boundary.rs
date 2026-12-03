use quorum::projection::{Projection, Tape};
use quorum::replay::{self, Mode};
use quorum::tape::{self, Header, NodeSpec, WorldConfig};
use quorum::{
    Context, CrashArm, Desire, DesireId, Incarnation, Input, InputId, MessageId, Node, NodeId,
    Result, Simulator, Slot,
};
use serde_json::{Value, json};
use std::{cell::Cell, io, rc::Rc};

struct Probe {
    fixed: String,
    durable: Vec<Value>,
    volatile: Vec<Value>,
}

fn factory(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn Node>> {
    if spec.algorithm != "durable-probe" {
        return Err("unknown probe algorithm".into());
    }
    let fixed = spec.config["fixed"]
        .as_str()
        .ok_or("missing fixed probe configuration")?
        .to_owned();
    let mut durable = Vec::with_capacity(records.len());
    for record in records {
        let object = record
            .as_object()
            .ok_or("probe record is not a remembered value")?;
        if object.len() != 2
            || object.get("record") != Some(&json!("remember"))
            || !object.contains_key("value")
        {
            return Err("probe record is not a remembered value".into());
        }
        durable.push(object["value"].clone());
    }
    Ok(Box::new(Probe {
        fixed,
        durable,
        volatile: Vec::new(),
    }))
}

impl Probe {
    fn batch(&mut self, ctx: &mut Context, value: &Value) {
        for desire in serde_json::from_value::<Vec<Desire>>(value.clone()).unwrap() {
            match desire {
                Desire::Save { record } => {
                    ctx.save(&record);
                    self.durable.push(record["value"].clone());
                }
                Desire::Send { to, message } => ctx.send(to, message),
                Desire::Commit { slot, entry } => ctx.commit(slot, entry),
            }
        }
    }
}

impl Node for Probe {
    fn receive(&mut self, ctx: &mut Context, input: &Input) {
        match input {
            Input::Client { payload, .. } => match payload["op"].as_str().unwrap() {
                "save" => {
                    ctx.save(json!({"record":"remember","value":payload["value"]}));
                    self.durable.push(payload["value"].clone());
                }
                "volatile" => self.volatile.push(payload["value"].clone()),
                "probe" => ctx.send(
                    NodeId(9),
                    json!({"fixed":self.fixed,"durable":self.durable,"volatile":self.volatile}),
                ),
                "send" => ctx.send(NodeId(1), &payload["value"]),
                "claim" => ctx.commit(Slot(0), &payload["value"]),
                "poison" => ctx.save(json!({"record":"unsupported"})),
                "batch" => self.batch(ctx, &payload["value"]),
                _ => panic!("unknown probe command"),
            },
            Input::Message { envelope, .. } => {
                if let Some(batch) = envelope.payload.get("batch") {
                    self.batch(ctx, batch);
                } else {
                    ctx.save(json!({"record":"remember","value":envelope.payload}));
                    self.durable.push(envelope.payload.clone());
                }
            }
            Input::Tick { .. } => {}
        }
    }
}

fn header(tick_interval: u64) -> Header {
    let mut header = Header::new(
        "replacement-boundary",
        17,
        WorldConfig {
            base_latency: 1,
            jitter: 0,
            tick_interval,
            deadlock_threshold: 100,
        },
        (0..2)
            .map(|node| NodeSpec {
                node: NodeId(node),
                algorithm: "durable-probe".into(),
                config: json!({"fixed":"configuration"}),
            })
            .collect(),
        vec![],
    );
    header.schema = 2;
    header
}

fn world(tick_interval: u64) -> Simulator {
    let mut sim = Simulator::new(header(tick_interval), Box::new(io::sink()), factory).unwrap();
    sim.spawn_all().unwrap();
    sim
}

fn command(sim: &mut Simulator, op: &str, value: Value) {
    sim.client_message(NodeId(0), json!({"op":op,"value":value}))
        .unwrap();
}

fn observation(sim: &mut Simulator) -> Value {
    command(sim, "probe", Value::Null);
    sim.rows()
        .iter()
        .rev()
        .find(|row| row.what == "desire" && row.why == "send")
        .unwrap()
        .get("message")
        .unwrap()
}

fn finish(mut sim: Simulator, reason: &str) -> Tape {
    sim.finalize(reason).unwrap();
    sim.check_projection().unwrap();
    let bytes = tape::encode(sim.rows());
    let source = Tape::read(&bytes).unwrap();
    for end in 0..=source.rows.len() {
        Projection::from_rows(&source.rows[..end]).unwrap();
    }
    replay::replay(&source, Mode::Strict, factory).unwrap();
    source
}

struct Watched {
    inner: Box<dyn Node>,
    deaths: Rc<Cell<usize>>,
}
impl Node for Watched {
    fn receive(&mut self, ctx: &mut Context, input: &Input) {
        self.inner.receive(ctx, input);
    }
}
impl Drop for Watched {
    fn drop(&mut self) {
        self.deaths.set(self.deaths.get() + 1);
    }
}

#[test]
fn crash_drops_the_object_and_repeated_replacement_uses_the_entire_local_stream() {
    let deaths = Rc::new(Cell::new(0));
    let witnessed = Rc::clone(&deaths);
    let mut sim = Simulator::new(header(0), Box::new(io::sink()), move |spec, records| {
        Ok(Box::new(Watched {
            inner: factory(spec, records)?,
            deaths: Rc::clone(&witnessed),
        }))
    })
    .unwrap();
    sim.spawn_all().unwrap();
    command(&mut sim, "save", json!("a"));
    command(&mut sim, "volatile", json!("private"));
    assert_eq!(
        observation(&mut sim),
        json!({"fixed":"configuration","durable":["a"],"volatile":["private"]})
    );
    sim.crash(NodeId(0)).unwrap();
    assert_eq!(deaths.get(), 1);
    assert_eq!(sim.live_incarnation(NodeId(0)), None);
    sim.recover(NodeId(0)).unwrap();
    assert_eq!(deaths.get(), 1);
    assert_eq!(sim.live_incarnation(NodeId(0)), Some(Incarnation(1)));
    assert_eq!(
        observation(&mut sim),
        json!({"fixed":"configuration","durable":["a"],"volatile":[]})
    );
    command(&mut sim, "save", json!("b"));
    sim.crash(NodeId(0)).unwrap();
    assert_eq!(deaths.get(), 2);
    sim.recover(NodeId(0)).unwrap();
    assert_eq!(sim.live_incarnation(NodeId(0)), Some(Incarnation(2)));
    assert_eq!(
        observation(&mut sim),
        json!({"fixed":"configuration","durable":["a","b"],"volatile":[]})
    );
    let source = finish(sim, "horizon");
    let recovered: Vec<_> = source
        .rows
        .iter()
        .filter(|row| row.what == "recover")
        .collect();
    assert_eq!(
        recovered
            .iter()
            .map(|row| row.get::<usize>("save_count").unwrap())
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(
        source.projection.lifetimes[&NodeId(0)]
            .iter()
            .map(|lifetime| lifetime.incarnation)
            .collect::<Vec<_>>(),
        [Incarnation(0), Incarnation(1), Incarnation(2)]
    );
    let final_records = &source.projection.persistent[&NodeId(0)];
    for (index, row) in recovered.iter().enumerate() {
        assert_eq!(
            row.get::<String>("save_prefix_sha256").unwrap(),
            tape::save_prefix_hash(&final_records[..=index])
        );
    }
}

#[test]
fn failed_reconstruction_stays_down_and_does_not_consume_an_incarnation() {
    let mut sim = world(0);
    command(&mut sim, "poison", Value::Null);
    sim.crash(NodeId(0)).unwrap();
    for _ in 0..2 {
        assert_eq!(
            sim.recover(NodeId(0)).unwrap_err(),
            "probe record is not a remembered value"
        );
        assert_eq!(sim.live_incarnation(NodeId(0)), None);
        let row = sim.rows().last().unwrap();
        assert_eq!(row.what, "recover");
        assert_eq!(row.get::<String>("outcome").unwrap(), "failed");
        assert_eq!(
            row.get::<Incarnation>("previous_incarnation").unwrap(),
            Incarnation(0)
        );
        assert_eq!(
            row.get::<Incarnation>("incarnation").unwrap(),
            Incarnation(0)
        );
        assert_eq!(row.get::<usize>("save_count").unwrap(), 1);
    }
    command(&mut sim, "probe", Value::Null);
    assert_eq!(
        sim.rows().last().unwrap().get::<String>("reason").unwrap(),
        "crashed_recipient"
    );
    let source = finish(sim, "horizon");
    assert_eq!(source.projection.incarnations[&NodeId(0)], Incarnation(0));
    assert_eq!(source.projection.lifetimes[&NodeId(0)].len(), 1);
    assert!(source.projection.nodes[&NodeId(0)]);
    let error = replay::replay(&source, Mode::Strict, |spec, _| factory(spec, &[])).unwrap_err();
    assert!(error.contains("reconstruction diverges"));
}

fn crossing_capture() -> Tape {
    let mut sim = world(1);
    command(&mut sim, "send", json!({"crossed":"lifetimes"}));
    let admitted = sim.pending().to_vec();
    for node in [NodeId(0), NodeId(1)] {
        sim.crash(node).unwrap();
        sim.recover(node).unwrap();
    }
    assert_eq!(sim.pending(), admitted.as_slice());
    sim.run(1).unwrap();
    finish(sim, "horizon")
}

#[test]
fn admitted_envelopes_cross_both_endpoint_replacements_without_protocol_metadata() {
    let source = crossing_capture();
    assert_eq!(
        tape::encode(&source.rows),
        tape::encode(&crossing_capture().rows)
    );
    let dispatch = source
        .rows
        .iter()
        .find(|row| row.what == "dispatch" && row.why == "message")
        .unwrap();
    assert_eq!(
        dispatch.get::<Incarnation>("from_incarnation").unwrap(),
        Incarnation(0)
    );
    assert_eq!(
        dispatch.get::<Incarnation>("to_incarnation").unwrap(),
        Incarnation(1)
    );
    assert_eq!(
        dispatch.get::<Incarnation>("incarnation").unwrap(),
        Incarnation(1)
    );
    assert_eq!(
        serde_json::to_value(dispatch.input().unwrap()).unwrap(),
        json!({
            "type":"message", "input_id":1,
            "envelope":{"message_id":0,"parent_desire_id":0,"from":0,"to":1,
                        "payload":{"crossed":"lifetimes"},"send_tick":0,"deliver_tick":1}
        })
    );
    assert_eq!(
        source.projection.persistent[&NodeId(1)],
        [json!({"record":"remember","value":{"crossed":"lifetimes"}})]
    );
}

#[test]
fn lifecycle_and_message_incarnation_forgery_is_rejected() {
    let source = crossing_capture();
    for (what, why, field) in [
        ("spawn", "node", "incarnation"),
        ("dispatch", "client", "incarnation"),
        ("desire", "send", "incarnation"),
        ("close", "receive", "incarnation"),
        ("attempt", "send", "from_incarnation"),
        ("result", "send", "incarnation"),
        ("arrive", "message", "from_incarnation"),
        ("dispatch", "message", "to_incarnation"),
        ("crash", "node", "incarnation"),
        ("recover", "node", "previous_incarnation"),
        ("recover", "node", "save_count"),
    ] {
        let mut rows = source.rows.clone();
        let row = rows
            .iter_mut()
            .find(|row| row.what == what && row.why == why)
            .unwrap_or_else(|| panic!("no {what}/{why} row"));
        assert!(
            row.fields.get(field).is_some(),
            "missing {what}/{why}/{field}"
        );
        row.fields[field] = json!(99);
        assert!(
            Projection::from_rows(&rows).is_err(),
            "accepted forged {what}/{why}/{field}"
        );
    }
    let mut rows = source.rows.clone();
    rows.iter_mut()
        .find(|row| row.what == "recover")
        .unwrap()
        .fields["save_prefix_sha256"] = json!("not-the-prefix");
    assert!(Projection::from_rows(&rows).is_err());
}

#[test]
fn replay_does_not_use_a_future_save_to_reconstruct_an_earlier_lifetime() {
    let mut sim = world(0);
    command(&mut sim, "save", json!("before recovery"));
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    assert_eq!(
        observation(&mut sim),
        json!({"fixed":"configuration","durable":["before recovery"],"volatile":[]})
    );
    command(&mut sim, "poison", Value::Null);
    let source = finish(sim, "horizon");
    let final_records = &source.projection.persistent[&NodeId(0)];
    let error = replay::replay(&source, Mode::Strict, |spec, records| {
        factory(
            spec,
            if records.is_empty() {
                records
            } else {
                final_records
            },
        )
    })
    .unwrap_err();
    assert!(error.contains("reconstruction diverges"));
}

#[test]
fn relearning_is_fulfilled_but_a_second_claim_in_the_same_incarnation_is_refused() {
    let mut sim = world(0);
    command(&mut sim, "claim", json!("chosen"));
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    command(&mut sim, "claim", json!("chosen"));
    assert!(
        sim.client_message(NodeId(0), json!({"op":"claim","value":"chosen"}))
            .unwrap_err()
            .contains("duplicate_commit")
    );
    let source = finish(sim, "refused");
    let claims: Vec<_> = source
        .rows
        .iter()
        .filter(|row| row.what == "result" && row.why == "commit")
        .map(|row| {
            (
                row.get::<String>("classification").unwrap(),
                row.get::<String>("outcome").unwrap(),
            )
        })
        .collect();
    assert_eq!(
        claims,
        [
            ("first_claim".into(), "fulfilled".into()),
            ("relearning".into(), "fulfilled".into()),
            ("duplicate".into(), "refused".into())
        ]
    );
    assert_eq!(
        source.projection.chosen[&NodeId(0)][&Slot(0)],
        json!("chosen")
    );
}

#[test]
fn a_replacement_cannot_conflict_with_its_predecessors_claim() {
    let mut sim = world(0);
    command(&mut sim, "claim", json!("chosen"));
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    assert!(
        sim.client_message(NodeId(0), json!({"op":"claim","value":"different"}))
            .unwrap_err()
            .contains("self_split_brain")
    );
    let source = finish(sim, "refused");
    let conflict = source
        .rows
        .iter()
        .rev()
        .find(|row| row.what == "result")
        .unwrap();
    assert_eq!(
        conflict.get::<String>("classification").unwrap(),
        "conflict"
    );
    assert_eq!(
        source.projection.chosen[&NodeId(0)][&Slot(0)],
        json!("chosen")
    );
}

#[test]
fn relearning_does_not_reset_distinct_slot_progress() {
    let mut h = header(0);
    h.world.deadlock_threshold = 1;
    let mut sim = Simulator::new(h, Box::new(io::sink()), factory).unwrap();
    sim.spawn_all().unwrap();
    command(&mut sim, "claim", json!("chosen"));
    assert!(sim.run(1).unwrap());
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    command(&mut sim, "claim", json!("chosen"));
    assert!(sim.run(2).unwrap());
    assert!(!sim.run(3).unwrap());
    let deadlock = sim.rows().last().unwrap();
    assert_eq!(deadlock.what, "deadlock");
    assert_eq!(deadlock.get::<u64>("ticks_since_progress").unwrap(), 2);
    finish(sim, "no_progress");
}

fn representative_batch() -> Vec<Desire> {
    vec![
        Desire::Save {
            record: json!({"record":"remember","value":"a"}),
        },
        Desire::Send {
            to: NodeId(1),
            message: json!("admitted"),
        },
        Desire::Save {
            record: json!({"record":"remember","value":"b"}),
        },
        Desire::Commit {
            slot: Slot(0),
            entry: json!("chosen"),
        },
        Desire::Send {
            to: NodeId(9),
            message: json!("last"),
        },
    ]
}

fn cut_capture(completed: usize) -> Tape {
    let batch = representative_batch();
    let mut sim = world(0);
    let selected = sim.next_input_id();
    sim.arm_crash(NodeId(0), selected, completed).unwrap();
    command(&mut sim, "batch", serde_json::to_value(&batch).unwrap());
    assert_eq!(sim.crash_arm(), None);
    assert_eq!(sim.live_incarnation(NodeId(0)), None);
    let crash = sim.rows().last().unwrap();
    assert_eq!(crash.what, "crash");
    assert_eq!(
        crash.get::<CrashArm>("cut").unwrap(),
        CrashArm {
            node: NodeId(0),
            incarnation: Incarnation(0),
            input_id: selected,
            completed_results: completed,
        }
    );
    let abandoned: Vec<_> = (completed..batch.len())
        .map(|id| DesireId(id as u64))
        .collect();
    assert_eq!(
        crash.get::<Vec<DesireId>>("abandoned_desires").unwrap(),
        abandoned
    );
    assert_eq!(
        crash.get::<Option<InputId>>("input_id").unwrap(),
        (completed < batch.len()).then_some(selected)
    );
    let prefix = Projection::from_rows(&sim.rows()[..sim.rows().len() - 1]).unwrap();
    assert_eq!(
        prefix.tail(),
        if completed < batch.len() {
            "interrupted_drain"
        } else {
            "between_turns"
        }
    );
    assert_eq!(prefix.account().unreached_desires, abandoned);
    let records: Vec<_> = batch[..completed]
        .iter()
        .filter_map(|desire| {
            if let Desire::Save { record } = desire {
                Some(record.clone())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(sim.persistent()[&NodeId(0)], records);
    assert_eq!(
        sim.pending().len(),
        usize::from(completed >= 2) + usize::from(completed == 5)
    );
    sim.client_message(
        NodeId(1),
        json!({"op":"volatile","value":"unrelated work continues"}),
    )
    .unwrap();
    sim.recover(NodeId(0)).unwrap();
    let durable: Vec<_> = records
        .iter()
        .map(|record| record["value"].clone())
        .collect();
    assert_eq!(
        observation(&mut sim),
        json!({"fixed":"configuration","durable":durable,"volatile":[]})
    );
    sim.run(1).unwrap();
    let source = finish(sim, "horizon");
    assert!(!source.rows.iter().any(|row| {
        matches!(row.what.as_str(), "attempt" | "result")
            && row
                .get::<DesireId>("desire_id")
                .is_ok_and(|id| abandoned.contains(&id))
    }));
    assert_eq!(
        source.projection.chosen[&NodeId(0)].get(&Slot(0)),
        (completed >= 4).then_some(&json!("chosen"))
    );
    source
}

#[test]
fn every_completed_result_cut_preserves_only_fulfilled_effects_and_never_retries_the_suffix() {
    for completed in 0..=representative_batch().len() {
        assert_eq!(
            tape::encode(&cut_capture(completed).rows),
            tape::encode(&cut_capture(completed).rows)
        );
    }
}

#[test]
fn an_empty_answer_cut_is_between_turns_but_keeps_its_armed_target() {
    let mut sim = world(0);
    let input = sim.next_input_id();
    sim.arm_crash(NodeId(0), input, 0).unwrap();
    command(&mut sim, "volatile", json!("not durable"));
    let crash = sim.rows().last().unwrap();
    assert_eq!(crash.get::<Option<InputId>>("input_id").unwrap(), None);
    assert_eq!(crash.get::<Vec<DesireId>>("abandoned_desires").unwrap(), []);
    assert_eq!(crash.get::<CrashArm>("cut").unwrap().input_id, input);
    assert_eq!(
        Projection::from_rows(&sim.rows()[..sim.rows().len() - 1])
            .unwrap()
            .tail(),
        "between_turns"
    );
    assert_eq!(sim.crash_arm(), None);
    sim.recover(NodeId(0)).unwrap();
    assert_eq!(
        observation(&mut sim),
        json!({"fixed":"configuration","durable":[],"volatile":[]})
    );
    finish(sim, "horizon");
}

#[test]
fn refusal_wins_at_the_selected_result_and_before_a_later_cut() {
    for completed in [2, 3] {
        let mut sim = world(0);
        sim.client_message(NodeId(1), json!({"op":"claim","value":"existing"}))
            .unwrap();
        let input = sim.next_input_id();
        sim.arm_crash(NodeId(0), input, completed).unwrap();
        let batch = vec![
            Desire::Save {
                record: json!({"record":"remember","value":"survives"}),
            },
            Desire::Commit {
                slot: Slot(0),
                entry: json!("conflict"),
            },
            Desire::Send {
                to: NodeId(1),
                message: json!("unreached"),
            },
        ];
        let error = sim
            .client_message(NodeId(0), json!({"op":"batch","value":batch}))
            .unwrap_err();
        assert!(error.contains("split_brain"));
        assert_eq!(sim.live_incarnation(NodeId(0)), Some(Incarnation(0)));
        assert!(!sim.rows().iter().any(|row| row.what == "crash"));
        let arm = sim.crash_arm().unwrap();
        assert_eq!(arm.completed_results, completed);
        let source = finish(sim, "refused");
        assert_eq!(source.projection.account().crash_arm, Some(arm));
        assert_eq!(source.projection.account().unreached_desires, [DesireId(3)]);
        assert_eq!(
            source.rows.last().unwrap().fields["account"]["crash_arm"],
            json!(arm)
        );
    }
}

#[test]
fn cuts_beyond_an_empty_or_nonempty_answer_are_scenario_errors_before_any_attempt() {
    for batch in [Vec::new(), representative_batch()] {
        let mut sim = world(0);
        sim.arm_crash(NodeId(0), sim.next_input_id(), batch.len() + 1)
            .unwrap();
        let error = sim
            .client_message(NodeId(0), json!({"op":"batch","value":batch}))
            .unwrap_err();
        assert_eq!(
            error,
            "scenario crash cut exceeds the returned answer length"
        );
        assert!(
            !sim.rows()
                .iter()
                .any(|row| matches!(row.what.as_str(), "attempt" | "result" | "crash"))
        );
        assert_eq!(sim.live_incarnation(NodeId(0)), Some(Incarnation(0)));
        assert!(sim.run(1).is_err());
        let source = finish(sim, "interrupted");
        assert_eq!(
            source
                .projection
                .account()
                .crash_arm
                .unwrap()
                .completed_results,
            batch.len() + 1
        );
    }
}

#[test]
fn an_unreached_arm_is_explicit_in_an_otherwise_finished_account() {
    let mut sim = world(0);
    sim.arm_crash(NodeId(0), InputId(100), 0).unwrap();
    let arm = sim.crash_arm();
    command(&mut sim, "volatile", json!("not the selected input"));
    let source = finish(sim, "horizon");
    assert_eq!(source.projection.account().crash_arm, arm);
    assert_eq!(
        source.rows.last().unwrap().fields["account"]["crash_arm"],
        json!(arm)
    );
}

fn resequence(rows: &mut [tape::Event]) {
    for (index, row) in rows.iter_mut().enumerate() {
        row.seq = index as u64;
    }
}

#[test]
fn a_crash_cannot_erase_an_open_attempt_or_close_an_unreturned_answer() {
    let source = cut_capture(2);
    let crash = source.rows.iter().find(|row| row.what == "crash").unwrap();
    for (what, why, tail) in [
        ("dispatch", "client", "open_invocation"),
        ("attempt", "send", "open_effect"),
    ] {
        let end = source
            .rows
            .iter()
            .position(|row| row.what == what && row.why == why)
            .unwrap()
            + 1;
        let mut rows = source.rows[..end].to_vec();
        let prefix = Projection::from_rows(&rows).unwrap();
        assert_eq!(prefix.tail(), tail);
        assert!(prefix.account().crash_arm.is_some());
        if tail == "open_effect" {
            assert_eq!(prefix.account().open_attempts, [DesireId(1)]);
            assert!(prefix.pending.is_empty());
        }
        rows.push(crash.clone());
        resequence(&mut rows);
        assert!(Projection::from_rows(&rows).is_err());
    }
}

#[test]
fn crash_ancestry_abandonment_and_drain_edge_forgery_are_rejected() {
    for completed in [1, 5] {
        let source = cut_capture(completed);
        for (field, forged) in [
            (
                "input_id",
                if completed == 5 {
                    json!(0)
                } else {
                    Value::Null
                },
            ),
            ("abandoned_desires", json!([2, 1, 3, 4])),
            ("cut", Value::Null),
            (
                "cut",
                json!({"node":0,"incarnation":0,"input_id":0,"completed_results":completed + 1}),
            ),
        ] {
            let mut rows = source.rows.clone();
            rows.iter_mut()
                .find(|row| row.what == "crash")
                .unwrap()
                .fields[field] = forged;
            assert!(
                Projection::from_rows(&rows).is_err(),
                "accepted {field} forgery at {completed}"
            );
        }
        let mut rows = source.rows.clone();
        rows.remove(rows.iter().position(|row| row.what == "crash").unwrap());
        resequence(&mut rows);
        assert!(
            Projection::from_rows(&rows).is_err(),
            "silently omitted armed crash"
        );
    }
    let source = cut_capture(1);
    let full = cut_capture(5);
    let mut retry = full
        .rows
        .iter()
        .find(|row| row.what == "attempt" && row.why == "send")
        .unwrap()
        .clone();
    retry.fields["incarnation"] = json!(1);
    retry.fields["from_incarnation"] = json!(1);
    let mut rows = source.rows;
    let recovered = rows.iter().position(|row| row.what == "recover").unwrap();
    rows.insert(recovered + 1, retry);
    resequence(&mut rows);
    assert!(
        Projection::from_rows(&rows).is_err(),
        "successor retried an abandoned desire"
    );
}

#[test]
fn ready_message_death_retires_only_its_old_tick_and_preserves_the_frozen_queue() {
    let mut h = header(1);
    h.nodes.push(NodeSpec {
        node: NodeId(2),
        algorithm: "durable-probe".into(),
        config: json!({"fixed":"configuration"}),
    });
    let mut sim = Simulator::new(h, Box::new(io::sink()), factory).unwrap();
    sim.spawn_all().unwrap();
    let message_answer = vec![
        Desire::Save {
            record: json!({"record":"remember","value":"before death"}),
        },
        Desire::Send {
            to: NodeId(9),
            message: json!("abandoned reply"),
        },
    ];
    let outgoing = vec![
        Desire::Send {
            to: NodeId(1),
            message: json!({"batch":message_answer}),
        },
        Desire::Send {
            to: NodeId(1),
            message: json!("later delivery to corpse"),
        },
        Desire::Send {
            to: NodeId(0),
            message: json!("unrelated ready delivery"),
        },
    ];
    command(&mut sim, "batch", serde_json::to_value(outgoing).unwrap());
    sim.arm_crash(NodeId(1), sim.next_input_id(), 1).unwrap();
    sim.run(1).unwrap();
    assert_eq!(sim.live_incarnation(NodeId(1)), None);
    let ticks: Vec<_> = sim
        .rows()
        .iter()
        .filter(|row| row.what == "dispatch" && row.why == "tick")
        .map(|row| row.get::<NodeId>("to").unwrap())
        .collect();
    assert_eq!(ticks, [NodeId(0), NodeId(2)]);
    let network: Vec<_> = sim
        .rows()
        .iter()
        .filter(|row| matches!(row.what.as_str(), "arrive" | "drop") && row.why == "message")
        .map(|row| {
            (
                row.what.as_str(),
                row.get::<MessageId>("message_id").unwrap(),
            )
        })
        .collect();
    assert_eq!(
        network,
        [
            ("arrive", MessageId(0)),
            ("drop", MessageId(1)),
            ("arrive", MessageId(2))
        ]
    );
    let dropped = sim.rows().iter().find(|row| row.what == "drop").unwrap();
    assert_eq!(
        dropped.get::<String>("reason").unwrap(),
        "crashed_recipient"
    );
    sim.recover(NodeId(1)).unwrap();
    sim.run(2).unwrap();
    let source = finish(sim, "horizon");
    let successor_ticks: Vec<_> = source
        .rows
        .iter()
        .filter(|row| {
            row.what == "dispatch"
                && row.why == "tick"
                && row.get::<NodeId>("to").unwrap() == NodeId(1)
        })
        .collect();
    assert_eq!(
        successor_ticks
            .iter()
            .map(|row| (row.when, row.get::<Incarnation>("incarnation").unwrap()))
            .collect::<Vec<_>>(),
        [(2, Incarnation(1))]
    );
    let mut forged = source.rows;
    let recovered = forged.remove(forged.iter().position(|row| row.what == "recover").unwrap());
    let crash = forged.iter().position(|row| row.what == "crash").unwrap();
    forged.insert(crash + 1, recovered);
    resequence(&mut forged);
    assert!(
        Projection::from_rows(&forged)
            .unwrap_err()
            .contains("frozen ready queue")
    );
}

#[test]
fn a_cut_at_the_final_empty_tick_does_not_suppress_no_progress() {
    let mut h = header(1);
    h.world.deadlock_threshold = 0;
    let mut sim = Simulator::new(h, Box::new(io::sink()), factory).unwrap();
    sim.spawn_all().unwrap();
    sim.arm_crash(NodeId(1), InputId(1), 0).unwrap();
    assert!(!sim.run(1).unwrap());
    let source = finish(sim, "no_progress");
    let crash = source
        .rows
        .iter()
        .position(|row| row.what == "crash")
        .unwrap();
    assert_eq!(
        source.rows[crash]
            .get::<Option<InputId>>("input_id")
            .unwrap(),
        None
    );
    assert_eq!(source.rows[crash + 1].what, "deadlock");
    assert_eq!(
        source.rows[crash + 1]
            .get::<u64>("ticks_since_progress")
            .unwrap(),
        1
    );
}
