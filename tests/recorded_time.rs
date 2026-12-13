use quorum::projection::{Projection, Tape};
use quorum::replay::{self, Mode};
use quorum::tape::{self, Event, NodeSpec};
use quorum::time::{self, Input, LocalTime, Node, Schedule, Start};
use quorum::{Context, Incarnation, InputId, NodeId, Result, Simulator, scenarios};
use serde_json::{Value, json};
use std::io;

const OWNER: NodeId = NodeId(0);
const PEER: NodeId = NodeId(1);

fn fixture() -> Simulator {
    Simulator::timed(
        scenarios::header("wake-custody").unwrap(),
        Box::new(io::sink()),
        scenarios::timed_factory,
    )
    .unwrap()
}

fn story() -> Vec<Event> {
    scenarios::capture("wake-custody", Box::new(io::sink()))
        .unwrap()
        .rows()
        .to_vec()
}

fn replayed(sim: &Simulator) -> Tape {
    sim.check_projection().unwrap();
    let tape = Tape::read(&tape::encode(sim.rows())).unwrap();
    let report = replay::timed(&tape, Mode::Strict, scenarios::timed_factory).unwrap();
    assert_eq!(report.uncertified_answers, 0);
    tape
}

fn index(rows: &[Event], at: u64, what: &str, why: &str) -> usize {
    rows.iter()
        .position(|r| r.when == at && r.what == what && r.why == why)
        .unwrap()
}

fn wakes(rows: &[Event]) -> Vec<(u64, u64)> {
    rows.iter()
        .filter(|r| r.what == "dispatch" && r.why == "wake")
        .map(|r| (r.when, r.get("observed_at").unwrap()))
        .collect()
}

#[test]
fn every_complete_prefix_replays_and_reports_only_owed_work() {
    let rows = story();
    assert_eq!(tape::encode(&rows), tape::encode(&story()));
    assert_eq!(wakes(&rows), [(8, 1008), (19, 26)]);
    let registrations: Vec<_> = rows
        .iter()
        .filter(|r| r.what == "result" && r.why == "schedule")
        .map(|r| (r.when, r.get::<Option<u64>>("deadline").unwrap()))
        .collect();
    assert_eq!(
        registrations,
        [
            (0, Some(1004)),
            (1, Some(1006)),
            (2, None),
            (2, Some(1006)),
            (8, Some(1012)),
            (12, Some(1014)),
            (15, Some(26)),
            (19, Some(30))
        ]
    );
    let sends: Vec<_> = rows
        .iter()
        .filter(|r| r.when == 8 && r.what == "result" && r.why == "send")
        .map(|r| r.get::<String>("message").unwrap())
        .collect();
    assert_eq!(sends, ["first", "second"]);

    let mut p = Projection::default();
    assert_eq!(p.tail(), "empty");
    for (i, row) in rows.iter().enumerate() {
        p.apply(row).unwrap();
        let prefix = Tape::read(&tape::encode(&rows[..=i])).unwrap();
        let report = replay::timed(&prefix, Mode::Strict, scenarios::timed_factory).unwrap();
        assert_eq!(report.tail, p.tail());
        assert_eq!(prefix.projection.account(), p.account());
        let account = p.account();
        let time = account.time.unwrap();
        assert!(account.due_ticks.is_empty() && account.no_progress_due.is_none());
        if row.what == "spawn" || row.what == "recover" {
            assert_eq!(p.tail(), "awaiting_start");
            assert_eq!(time.awaiting_start, Some(row.get("node").unwrap()));
        }
        if row.what == "advance" && row.when == 8 {
            assert_eq!(time.due_wakes, [OWNER]);
        }
        if row.when == 12 {
            assert!(
                time.due_wakes.is_empty(),
                "no early duty during queued contacts"
            );
            if row.what == "advance" {
                assert_eq!(account.due_messages.len(), 2);
            }
        }
        if row.what == "dispatch" && row.why == "wake" {
            assert_eq!(time.clocks[&OWNER].registration, None);
        }
        if row.what == "crash" {
            assert!(!time.clocks.contains_key(&OWNER));
            assert_eq!(account.queued.len(), 1);
        }
        if row.when == 16 && row.what == "arrive" {
            assert_eq!(row.get::<u64>("send_tick").unwrap(), 13);
            assert_eq!(
                row.get::<Incarnation>("to_incarnation").unwrap(),
                Incarnation(1)
            );
        }
    }
    assert_eq!(p.tail(), "finalized");
    assert_eq!(
        p.persistent[&OWNER],
        [json!({"start":1}), json!({"start":2})]
    );
    assert!(p.inputs.is_empty());
    assert_eq!(p.timed_inputs.len(), 17);
}

#[test]
fn named_cuts_witness_abandonment_full_publication_and_refusal() {
    let w = scenarios::capture("wake-cuts", Box::new(io::sink())).unwrap();
    let tape = replayed(&w);
    let rows = w.rows();
    assert_eq!(wakes(rows), [(14, 14), (14, 314)]);
    let drops: Vec<_> = rows
        .iter()
        .filter(|r| r.what == "drop")
        .map(|r| r.when)
        .collect();
    assert_eq!(drops, [6, 10]);
    let failed = &rows[index(rows, 16, "recover", "node")];
    assert_eq!(failed.fields["outcome"], "failed");
    assert_eq!(failed.fields["reason"], "fixture peer retired");
    assert!(failed.fields["offset"].is_null());

    let mut p = Projection::default();
    let mut cuts = Vec::new();
    let mut refusals = Vec::new();
    for (i, row) in rows.iter().enumerate() {
        p.apply(row).unwrap();
        let prefix = Tape::read(&tape::encode(&rows[..=i])).unwrap();
        let report = replay::timed(&prefix, Mode::Strict, scenarios::timed_factory).unwrap();
        assert_eq!(report.tail, p.tail());
        assert_eq!(prefix.projection.account(), p.account());
        assert_eq!(p.overtaken_arm(), None);
        match p.tail() {
            "awaiting_crash" => cuts.push((row.when, p.clocks[&OWNER].registration)),
            "refused" => refusals.push((row.when, row.fields["deadline"].clone())),
            _ => (),
        }
        if row.what == "crash" {
            assert!(!p.clocks.contains_key(&row.get::<NodeId>("node").unwrap()));
        }
    }
    assert_eq!(cuts, [(6, Some(LocalTime(104))), (10, Some(LocalTime(64)))]);
    assert_eq!(refusals, [(16, json!(16))]);
    assert_eq!(p.tail(), "finalized");
    assert_eq!(p.stopped.as_deref(), Some("non_future_deadline"));
    assert_eq!(p.clocks[&OWNER].registration, Some(LocalTime(18)));
    assert!(!p.clocks.contains_key(&PEER));
    assert_eq!(p.persistent[&OWNER].len(), 4);

    // Projection knows which desire was abandoned, not what the node wanted.
    let mut changed = rows.to_vec();
    let schedule = index(rows, 6, "desire", "schedule");
    assert_eq!(changed[schedule].fields["deadline"], 110);
    changed[schedule].fields["deadline"] = json!(111);
    let changed = Tape::read(&tape::encode(&changed)).unwrap();
    assert_eq!(tape.projection.abandoned, changed.projection.abandoned);
    let err = replay::timed(&changed, Mode::Strict, scenarios::timed_factory).unwrap_err();
    assert!(err.contains("schedule"), "{err}");
}

#[test]
fn overtaken_cut_is_reported_not_retargeted_or_disarmed() {
    let mut w = fixture();
    w.spawn_all().unwrap();
    w.run(1).unwrap();
    w.arm_crash(OWNER, w.next_input_id(), 0).unwrap();
    let arm = w.crash_arm().unwrap();
    w.pause(OWNER).unwrap();
    w.client_message(PEER, "noise").unwrap();
    let admitted = index(w.rows(), 1, "external", "client");
    let p = Projection::from_rows(&w.rows()[..=admitted]).unwrap();
    assert_eq!(p.overtaken_arm(), None);
    assert_eq!(w.check_projection().unwrap().overtaken_arm(), Some(arm));
    w.run(3).unwrap();
    w.resume(OWNER).unwrap();
    w.run(6).unwrap();
    assert_eq!(w.crash_arm(), Some(arm));
    assert!(w.arm_crash(OWNER, w.next_input_id(), 0).is_err());
    w.crash(OWNER).unwrap();
    assert!(
        w.recover_with(
            OWNER,
            Start {
                offset: 0,
                cut: Some(0)
            }
        )
        .is_err()
    );
    w.recover(OWNER).unwrap();
    w.finalize("horizon").unwrap();
    let p = replayed(&w).projection;
    assert_eq!(p.account().crash_arm, Some(arm));
    assert_eq!(p.summary()["overtaken_arm"], json!(arm));
}

#[test]
fn resume_delivers_queued_contact_before_testing_the_registration() {
    for (both, contact, expected) in [
        (false, true, false),
        (true, true, true),
        (false, false, true),
    ] {
        let mut w = fixture();
        w.spawn_all().unwrap();
        if both {
            w.client_message(OWNER, "both").unwrap();
        }
        w.run(3).unwrap();
        w.pause(OWNER).unwrap();
        let before = (w.rows().len(), w.next_input_id());
        assert!(w.client_message(OWNER, "forbidden").is_err());
        assert!(w.pause(OWNER).is_err());
        assert_eq!(before, (w.rows().len(), w.next_input_id()));
        w.client_message(PEER, "noise").unwrap();
        if contact {
            w.client_message(PEER, "contact").unwrap();
        }
        w.run(7).unwrap();
        assert!(!w.rows().iter().any(|r| r.what == "arrive"));
        assert_eq!(w.pending().len(), 1 + usize::from(contact));
        w.resume(OWNER).unwrap();
        assert!(w.resume(OWNER).is_err());
        assert!(
            w.check_projection()
                .unwrap()
                .account()
                .time
                .unwrap()
                .due_wakes
                .is_empty()
        );
        w.run(8).unwrap();
        let rows = w.rows();
        let want = if expected { vec![(8, 8)] } else { vec![] };
        assert_eq!(wakes(rows), want);
        let before_wake = rows
            .iter()
            .position(|r| r.why == "wake")
            .unwrap_or(rows.len());
        let before = Projection::from_rows(&rows[..before_wake]).unwrap();
        assert_eq!(
            before.account().time.unwrap().due_wakes,
            if expected { vec![OWNER] } else { vec![] }
        );
        if expected {
            assert_eq!(before.tail(), "awaiting_dispatch");
        }
        if both {
            // Contact changed the first deadline but the other is still due.
            assert!(
                rows[..before_wake]
                    .iter()
                    .all(|r| r.when != 8 || r.why != "schedule")
            );
            assert_eq!(
                rows[index(rows, 8, "desire", "send")].fields["message"],
                "second"
            );
        }
        w.finalize("horizon").unwrap();
        replayed(&w);
    }
}

#[test]
fn cuts_count_publications_and_retire_them_even_after_the_last_result() {
    for completed in 0..=2 {
        let mut w = fixture();
        w.spawn_with(
            OWNER,
            Start {
                offset: 1000,
                cut: Some(completed),
            },
        )
        .unwrap();
        assert!(w.live_incarnation(OWNER).is_none());
        let p = w.check_projection().unwrap();
        assert!(p.clocks.is_empty());
        assert_eq!(p.effects, completed);
        assert_eq!(
            p.abandoned.get(&InputId(0)).map_or(0, Vec::len),
            2 - completed
        );
        assert_eq!(p.persistent[&OWNER].len(), usize::from(completed >= 1));
        let crash = index(w.rows(), 0, "crash", "node");
        let before = Projection::from_rows(&w.rows()[..crash]).unwrap();
        assert_eq!(before.tail(), "awaiting_crash");
        assert_eq!(
            before.clocks[&OWNER].registration,
            (completed == 2).then_some(LocalTime(1004))
        );
        w.run(2).unwrap();
        w.recover_with(
            OWNER,
            Start {
                offset: 7,
                cut: None,
            },
        )
        .unwrap();
        w.run(6).unwrap();
        assert_eq!(wakes(w.rows()), [(6, 13)]);
        w.finalize("horizon").unwrap();
        replayed(&w);
    }
}

#[test]
fn interrupted_message_and_wake_cannot_leave_a_duty_for_the_next_life() {
    for event in ["replace", "clear", "wake", "contact"] {
        for completed in 0..=if event == "wake" { 2 } else { 1 } {
            let mut w = fixture();
            w.spawn_all().unwrap();
            w.run(3).unwrap();
            if event == "contact" {
                w.client_message(PEER, "contact").unwrap();
            }
            w.arm_crash(OWNER, w.next_input_id(), completed).unwrap();
            if event == "clear" || event == "replace" {
                w.client_message(OWNER, event).unwrap();
            } else {
                w.step().unwrap();
            }
            assert!(w.crash_arm().is_none());
            assert!(!w.check_projection().unwrap().clocks.contains_key(&OWNER));
            w.recover_with(
                OWNER,
                Start {
                    offset: 7,
                    cut: Some(2),
                },
            )
            .unwrap();
            assert!(w.live_incarnation(OWNER).is_none());
            w.recover(OWNER).unwrap();
            w.run(8).unwrap();
            w.finalize("horizon").unwrap();
            let tape = replayed(&w);
            assert_eq!(tape.projection.incarnations[&OWNER], Incarnation(2));
            assert_eq!(wakes(w.rows()).len(), if event == "wake" { 2 } else { 1 });
        }
    }
}

fn rejected(rows: &[Event], expected: &str) {
    let error = Projection::from_rows(rows).unwrap_err();
    assert!(error.contains(expected), "{error} (expected {expected})");
}

#[test]
fn projection_refuses_forged_clock_wakes_pause_and_effects() {
    let rows = story();
    let wake = index(&rows, 8, "dispatch", "wake");
    let advance = index(&rows, 12, "advance", "tick");
    let mut bad = rows.clone();
    bad[wake].fields["observed_at"] = json!(8);
    rejected(&bad, "local clock");
    let mut bad = rows.clone();
    let recovery = index(&rows, 15, "dispatch", "start");
    bad[recovery].fields["observed_at"] = json!(1015);
    rejected(&bad, "local clock");

    // Replace the required next action with a well-shaped but unearned one.
    let insert_wake = |pos: usize, id: u64, when: u64, offset: u64, life: u64| {
        let mut prefix = rows[..pos].to_vec();
        let mut event = rows[wake].clone();
        event.seq = pos as u64;
        event.when = when;
        event.fields["observed_at"] = json!(when + offset);
        event.fields["input_id"] = json!(id);
        event.fields["incarnation"] = json!(life);
        prefix.push(event);
        prefix
    };
    rejected(
        &insert_wake(index(&rows, 3, "advance", "tick") + 1, 5, 3, 1000, 0),
        "without a due registration",
    );
    rejected(
        &insert_wake(advance + 1, 10, 12, 1000, 0),
        "frozen ready queue",
    );
    rejected(
        &insert_wake(index(&rows, 8, "result", "schedule") + 1, 6, 8, 1000, 0),
        "without a due registration",
    );
    rejected(
        &insert_wake(index(&rows, 12, "result", "schedule") + 1, 12, 12, 1000, 0),
        "without a due registration",
    );
    rejected(
        &insert_wake(index(&rows, 15, "result", "schedule") + 1, 15, 15, 7, 0),
        "live incarnation",
    );
    let mut skipped = rows[..wake].to_vec();
    let mut next = rows[index(&rows, 9, "advance", "tick")].clone();
    next.seq = wake as u64;
    skipped.push(next);
    rejected(&skipped, "due Wake");

    let mut bad = rows.clone();
    bad[wake].why = "tick".into();
    rejected(&bad, "unknown discriminator");
    let mut bad = rows.clone();
    bad[0].fields["world"]["tick_interval"] = json!(1);
    rejected(&bad, "forbids legacy");
    let mut bad = rows.clone();
    let paused = index(&rows, 5, "pause", "node");
    bad[paused].fields["incarnation"] = json!(1);
    rejected(&bad, "pause transition");
    let mut bad = rows.clone();
    bad[1].fields.remove("incarnation");
    rejected(&bad, "requires fields");
    let mut bad = rows.clone();
    bad[index(&rows, 0, "result", "schedule")].fields["deadline"] = json!(1005);
    rejected(&bad, "effect differs");
    let mut bad = rows.clone();
    for row in bad
        .iter_mut()
        .filter(|r| r.why == "schedule" && r.when == 0)
    {
        row.fields["deadline"] = json!(1000);
    }
    rejected(&bad, "admission rules");
}

#[test]
fn replay_distinguishes_a_different_but_legal_registration_before_effects() {
    let mut rows = story();
    for row in rows
        .iter_mut()
        .filter(|r| r.why == "schedule" && r.when == 0)
    {
        row.fields["deadline"] = json!(1005);
    }
    let tape = Tape::read(&tape::encode(&rows)).unwrap();
    let reason = replay::timed(&tape, Mode::Strict, scenarios::timed_factory).unwrap_err();
    assert!(
        reason.contains("schedule") && reason.contains("0 earlier results"),
        "{reason}"
    );
    assert!(replay::replay(&tape, Mode::Strict, scenarios::factory).is_err());
    assert_eq!(
        quorum::paxos_account::examine(&tape::encode(&rows))["coverage"]["status"],
        "unsupported"
    );
}

// The fixture doesn't use ids. This checks the translation plumbing, not
// protocol token equality. A token test must also translate typed payloads.
struct Translated {
    inner: Box<dyn Node>,
    shift: u64,
    rename: fn(u64) -> u64,
}
impl Node for Translated {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let mut presented = input.clone();
        presented.observed_at.0 += self.shift;
        presented.input_id.0 = (self.rename)(input.input_id.0);
        self.inner.receive(ctx, &presented).map(|s| Schedule {
            deadline: s
                .deadline
                .map(|t| LocalTime(t.0.checked_sub(self.shift).unwrap())),
        })
    }
}

#[test]
fn local_time_offsets_and_id_translation_plumbing_preserve_fixture_answers() {
    let t = Tape::read(&tape::encode(&story())).unwrap();
    let renamings: [fn(u64) -> u64; 3] = [
        |id| id,
        |id| u64::MAX - id,
        |id| id.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(17),
    ];
    for rename in renamings {
        for shift in [false, true] {
            let factory = |spec: &NodeSpec, records: &[Value]| -> Result<Box<dyn Node>> {
                let delta = if records.is_empty() { 1000 } else { 7 };
                Ok(Box::new(Translated {
                    inner: scenarios::timed_factory(spec, records)?,
                    shift: if shift {
                        delta + 19 * spec.node.0 as u64
                    } else {
                        0
                    },
                    rename,
                }))
            };
            replay::timed(&t, Mode::Strict, factory).unwrap();
        }
    }
}

// Test-only inhabitants exercise the library seam. Only the named CLI
// scenarios above are covered by the application's build identity.
struct Probe;
impl Node for Probe {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let now = input.observed_at.0;
        let at = match &input.event {
            time::Event::Start => {
                ctx.save("saved");
                ctx.commit(quorum::Slot(0), "chosen");
                now.checked_add(1)?
            }
            time::Event::Wake => now.checked_add(1)?,
            time::Event::Client(value) => now.checked_sub(value.as_u64()?)?,
            time::Event::Message { .. } => return None,
        };
        Some(Schedule {
            deadline: Some(LocalTime(at)),
        })
    }
}

fn probe(_: &NodeSpec, _: &[Value]) -> Result<Box<dyn Node>> {
    Ok(Box::new(Probe))
}

fn probe_world() -> Simulator {
    Simulator::timed(
        scenarios::header("wake-custody").unwrap(),
        Box::new(io::sink()),
        probe,
    )
    .unwrap()
}

#[test]
fn nonfuture_arm_is_a_refused_result_not_a_clamped_or_erased_registration() {
    for age in [0, 1] {
        let mut w = probe_world();
        w.spawn_with(
            OWNER,
            Start {
                offset: 1000,
                cut: None,
            },
        )
        .unwrap();
        let reason = w.client_message(OWNER, age).unwrap_err();
        assert!(reason.contains("non_future_deadline"));
        let p = w.check_projection().unwrap();
        assert_eq!(p.stopped.as_deref(), Some("non_future_deadline"));
        assert_eq!(p.clocks[&OWNER].registration, Some(LocalTime(1001)));
        let row = w.rows().last().unwrap();
        assert_eq!(row.what, "result");
        assert_eq!(row.fields["outcome"], "refused");
        assert_eq!(row.fields["deadline"], 1000 - age);
        assert!(w.step().is_err());
        w.finalize("refused").unwrap();
        let t = Tape::read(&tape::encode(w.rows())).unwrap();
        replay::timed(&t, Mode::Strict, probe).unwrap();
    }
}

#[test]
fn simultaneous_wakes_keep_node_order_across_a_full_count_cut_and_relearning() {
    let mut w = probe_world();
    w.spawn(PEER).unwrap();
    w.spawn(OWNER).unwrap();
    w.arm_crash(OWNER, w.next_input_id(), 1).unwrap();
    w.step().unwrap();
    let ids: Vec<NodeId> = w
        .rows()
        .iter()
        .filter(|r| r.why == "wake")
        .map(|r| r.get("to").unwrap())
        .collect();
    assert_eq!(ids, [OWNER, PEER]);
    let wake = index(w.rows(), 1, "dispatch", "wake");
    let p = Projection::from_rows(&w.rows()[..wake]).unwrap();
    assert_eq!(p.account().time.unwrap().due_wakes, [OWNER, PEER]);
    let mut bad = w.rows().to_vec();
    bad[wake].fields["to"] = json!(PEER);
    bad[wake].who = tape::actor(PEER);
    rejected(&bad, "due Wake");
    let crash = index(w.rows(), 1, "crash", "node");
    let p = Projection::from_rows(&w.rows()[..crash]).unwrap();
    assert_eq!(p.tail(), "awaiting_crash");
    let p = Projection::from_rows(&w.rows()[..=crash]).unwrap();
    assert_eq!(p.account().time.unwrap().due_wakes, [PEER]);
    w.recover(OWNER).unwrap();
    let learned = index(w.rows(), 1, "result", "commit");
    assert_eq!(w.rows()[learned].fields["classification"], "relearning");
    w.finalize("horizon").unwrap();
    let t = Tape::read(&tape::encode(w.rows())).unwrap();
    replay::timed(&t, Mode::Strict, probe).unwrap();
}

#[test]
fn failed_construction_owes_neither_start_nor_arm() {
    fn reject(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn Node>> {
        if !records.is_empty() {
            return Err("fixture refuses restoration".into());
        }
        probe(spec, records)
    }
    let mut w = Simulator::timed(
        scenarios::header("wake-custody").unwrap(),
        Box::new(io::sink()),
        reject,
    )
    .unwrap();
    w.spawn(OWNER).unwrap();
    w.crash(OWNER).unwrap();
    let next = w.next_input_id();
    assert!(
        w.recover_with(
            OWNER,
            Start {
                offset: 9,
                cut: Some(0)
            }
        )
        .is_err()
    );
    assert_eq!(w.next_input_id(), next);
    let p = w.check_projection().unwrap();
    assert!(p.clocks.is_empty() && p.crash_arm.is_none());
    assert_eq!(p.tail(), "between_turns");
    assert_eq!(p.incarnations[&OWNER], Incarnation(0));
    assert!(w.rows().last().unwrap().fields["offset"].is_null());
    w.finalize("horizon").unwrap();
    let t = Tape::read(&tape::encode(w.rows())).unwrap();
    replay::timed(&t, Mode::Strict, reject).unwrap();
}

#[test]
fn local_time_never_wraps_or_partially_advances() {
    let mut w = probe_world();
    w.spawn_with(
        PEER,
        Start {
            offset: u64::MAX,
            cut: None,
        },
    )
    .unwrap();
    let count = w.rows().len();
    assert!(w.step().is_err());
    assert_eq!(w.tick(), 0);
    assert_eq!(w.rows().len(), count);
    w.check_projection().unwrap();
}
