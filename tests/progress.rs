//! The tape makes separate claims about custody, host service, authority,
//! learning, and current debt. None of these imply any of the others.
use quorum::projection::{Projection, Tape};
use quorum::replay::{self, Mode};
use quorum::tape::{self, Event};
use quorum::{NodeId, Simulator, progress, scenarios};
use serde_json::{Value, json};
use std::io;

fn read(rows: &[Event]) -> Tape {
    Tape::read(&tape::encode(rows)).unwrap()
}
fn capture(name: &str) -> Tape {
    let sim = scenarios::capture(&format!("judge-{name}"), Box::new(io::sink())).unwrap();
    let tape = read(sim.rows());
    let replay = replay::timed(&tape, Mode::Strict, scenarios::timed_factory).unwrap();
    assert_eq!(replay.uncertified_answers, 0);
    tape
}
fn report(name: &str) -> Value {
    let t = capture(name);
    let r = progress::examine(&t).unwrap();
    assert_eq!(r["source_sha256"], t.sha256);
    assert_eq!(r["setup"]["status"], "established", "{name}");
    assert_eq!(r["interval"]["observation_complete"], true);
    r
}
fn established(r: &Value) {
    assert_eq!(r["premises"]["status"], "established");
}
fn failure<'a>(r: &'a Value, kind: &str) -> &'a Value {
    assert_eq!(r["premises"]["status"], "failed");
    for name in ["acquisition", "knowledge"] {
        assert_eq!(r[name]["conclusion"], "no_conclusion");
    }
    r["premises"]["failures"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["kind"] == kind)
        .unwrap()
}
fn renumber(rows: &mut [Event]) {
    for (n, row) in rows.iter_mut().enumerate() {
        row.seq = n as u64;
    }
}

#[test]
fn quorum_needs_durable_provenance_and_first_service_in_that_dispatch() {
    let t = capture("idle");
    let r = progress::examine(&t).unwrap();
    established(&r);
    assert_eq!(r["acquisition"]["conclusion"], "satisfied");
    assert_eq!(r["knowledge"]["observation"], "not_requested");
    assert_eq!(r["open_work"]["status"], "none");
    let c = &r["acquisition"]["candidates"][0];
    let e = &c["epoch"];
    let vote = &e["votes"]["1"];
    let row = |l: &Value| &t.rows[l.as_u64().unwrap() as usize - 1];
    assert_eq!(row(&e["self_vote"]).fields["record"]["voted_for"], 0);
    let grant = &vote["grant"];
    assert_eq!(row(&grant["vote_save"]).fields["node"], 1);
    assert_eq!(row(&grant["vote_save"]).fields["record"]["voted_for"], 0);
    assert_eq!(
        row(&grant["request_send"]).fields["message_id"],
        row(&grant["request_dispatch"]).fields["message_id"]
    );
    assert_eq!(
        row(&grant["reply_send"]).fields["message_id"],
        row(&vote["dispatch"]).fields["message_id"]
    );
    assert_eq!(vote["dispatch"], e["quorum"]["line"]);
    for s in c["service"].as_array().unwrap() {
        assert_eq!(
            row(&s["sends"][0]).fields["parent_input_id"],
            e["quorum"]["input"]
        );
    }
    let no_vote = report("no-vote");
    established(&no_vote);
    assert_eq!(
        no_vote["acquisition"]["unbacked_grants"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(no_vote["acquisition"]["elections"][0]["votes"], json!({}));
    assert_eq!(no_vote["acquisition"]["conclusion"], "violated");
    let r = report("no-first");
    let missing = &r["acquisition"]["candidates"][0]["service"][1]["misses"][0];
    assert_eq!(missing["kind"], "missing_first_send");
    assert_eq!(missing["input"], e["quorum"]["line"]);
}

#[test]
fn no_issue_is_an_outcome_miss_not_a_host_excuse() {
    for name in ["no-arm", "no-rearm", "no-first", "omit-send"] {
        let r = report(name);
        established(&r);
        assert_eq!(r["acquisition"]["conclusion"], "violated", "{name}");
        assert_eq!(r["open_work"]["status"], "none");
        if name == "no-arm" {
            assert_eq!(r["premises"]["wakes"], 0);
            assert_eq!(r["premises"]["deliveries"], json!([]));
        }
    }
    let r = report("late-link");
    failure(&r, "directed_link");
    let fact = &failure(&r, "delivery")["evidence"];
    assert_eq!(
        (fact["from"].as_u64(), fact["to"].as_u64()),
        (Some(0), Some(2))
    );
    assert_eq!(fact["by"], 10);
    assert_eq!(fact["received_at"], 12);
    assert_eq!(r["acquisition"]["observation"], "met");
}

#[test]
fn service_needs_end_coverage_and_no_supersession() {
    let edge = report("gap-edge");
    let miss = report("gap-miss");
    for r in [&edge, &miss] {
        established(r);
    }
    assert_eq!(edge["acquisition"]["conclusion"], "satisfied");
    assert_eq!(miss["acquisition"]["conclusion"], "violated");
    let gap = &miss["acquisition"]["candidates"][0]["service"][1]["misses"][0];
    assert_eq!(gap["kind"], "end_gap");
    assert_eq!(gap["due"], 17);
    let rival = report("rival");
    established(&rival);
    assert_eq!(rival["acquisition"]["timely_quorum"], true);
    assert!(rival["acquisition"]["candidates"][0]["epoch"]["lost"].is_number());
    assert_eq!(rival["acquisition"]["conclusion"], "violated");
}

#[test]
fn continuity_majority_silent_links_and_outside_traffic_are_independent() {
    failure(&report("no-quorum"), "no_majority");
    failure(&report("outside"), "outside_interference");
    let silent = report("silent-link");
    let link = failure(&silent, "directed_link");
    assert_eq!(link["from"], 1);
    assert_eq!(link["to"], 2);
    assert_eq!(silent["premises"]["failures"].as_array().unwrap().len(), 1);
    established(&report("pause"));
    let long = report("long-pause");
    failure(&long, "excess_pause");
    assert!(failure(&long, "wake_service")["registration"].is_number());
    let learned = report("learned-link");
    failure(&learned, "directed_link");
    assert_eq!(learned["knowledge"]["observation"], "met");
    assert_eq!(learned["knowledge"]["targets"].as_array().unwrap().len(), 3);
}

#[test]
fn one_drain_by_row_not_tick_and_no_second_allowance() {
    let r = report("work");
    established(&r);
    let a = r["premises"]["deliveries"].as_array().unwrap();
    let cut = r["interval"]["marker"].as_u64().unwrap();
    for (i, d) in a[..4].iter().enumerate() {
        assert_eq!(d["old"], i < 2);
        assert_eq!(d["send"].as_u64().unwrap() < cut, i < 2);
        assert_eq!(d["by"], if i < 2 { 7 } else { 9 });
        assert_eq!(d["received_at"], 7);
    }
    assert_eq!(r["knowledge"]["conclusion"], "satisfied");
    assert_eq!(r["open_work"]["status"], "none");
    failure(&report("drain-late"), "opening_drain");
    established(&report("healed"));
}

#[test]
fn knowledge_is_by_occurrence_and_literal_deadline_not_eventual_value() {
    let r = report("duplicate");
    established(&r);
    assert_eq!(r["knowledge"]["placement"]["slot"], 1);
    assert_eq!(r["knowledge"]["conclusion"], "violated");
    assert_eq!(r["open_work"]["unknown"], json!([2]));
    assert_eq!(r["open_work"]["attempts"], json!([]));
    let r = report("late-knowledge");
    established(&r);
    assert_eq!(r["acquisition"]["conclusion"], "satisfied");
    assert_eq!(r["knowledge"]["by"], 12);
    assert_eq!(r["knowledge"]["targets"][2]["when"], 13);
    assert_eq!(r["knowledge"]["conclusion"], "violated");
    assert_eq!(r["open_work"]["status"], "none");
}

#[test]
fn observation_tail_can_discharge_delivery_but_never_knowledge_or_work() {
    let r = report("current");
    established(&r);
    assert_eq!(r["knowledge"]["targets"], json!([]));
    assert_eq!(r["knowledge"]["conclusion"], "violated");
    let attempts = r["open_work"]["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    for (a, d) in attempts
        .iter()
        .zip(r["premises"]["deliveries"].as_array().unwrap())
    {
        assert_eq!(a["send"], d["send"]);
        assert!(a["dispatch"].is_null());
        assert_eq!(d["received_at"], 7);
    }
}

#[test]
fn opening_is_a_declared_inter_turn_cut_not_a_search() {
    let mut t = capture("work");
    let i = t.projection.interval.unwrap() - 1;
    let marker = t.rows.remove(i);
    // Move the marker past the second Client, still between turns at tick 6.
    let j = t.rows.iter().position(|r| r.when == 7).unwrap();
    t.rows.insert(j, marker);
    renumber(&mut t.rows);
    let wrong = read(&t.rows);
    replay::timed(&wrong, Mode::Strict, scenarios::timed_factory).unwrap();
    let r = progress::examine(&wrong).unwrap();
    assert_eq!(r["setup"]["status"], "setup_not_reached");
    assert_ne!(r["knowledge"]["conclusion"], "satisfied");
    let mut t = capture("idle");
    let i = t.projection.interval.unwrap() - 1;
    for at in [2, 3, i] {
        let mut rows = t.rows.clone();
        rows.insert(at, rows[i].clone());
        renumber(&mut rows);
        assert!(Projection::from_rows(&rows[..=if at == i { i + 1 } else { at }]).is_err());
    }
    t.rows[i].fields["case_sha256"] = json!("0".repeat(64));
    assert!(progress::examine(&read(&t.rows)).is_err());
    t.rows[0].fields["seed"] = json!(8);
    assert!(
        progress::examine(&read(&t.rows))
            .unwrap_err()
            .contains("configuration")
    );
}

#[test]
fn every_prefix_of_positive_and_failed_controls_is_conservative() {
    for name in ["idle", "no-arm", "late-link", "current"] {
        let whole = capture(name);
        let mut prefix = Tape {
            rows: vec![],
            projection: Projection::default(),
            sha256: String::new(),
        };
        let mut failed = false;
        for row in &whole.rows {
            prefix.projection.apply(row).unwrap();
            prefix.rows.push(row.clone());
            let r = progress::examine(&prefix).unwrap();
            if failed {
                assert_eq!(r["premises"]["status"], "failed");
            }
            failed = r["premises"]["status"] == "failed";
            if row.what != "finalize" {
                assert_ne!(r["premises"]["status"], "established");
                for part in ["acquisition", "knowledge"] {
                    assert!(!matches!(
                        r[part]["conclusion"].as_str(),
                        Some("satisfied" | "violated")
                    ));
                }
            }
            if row.what == "interval" {
                assert_eq!(r["open_work"]["status"], "not_established");
            }
            if name == "idle" && row.when == 4 && r["acquisition"]["timely_quorum"] == true {
                let targets = r["acquisition"]["candidates"][0]["service"]
                    .as_array()
                    .unwrap();
                assert!(targets.iter().all(|s| s["misses"] == json!([])));
            }
        }
    }
}

#[test]
fn historical_no_progress_stays_a_distinct_slot_observation() {
    let mut header = scenarios::header("raft").unwrap();
    header.world.deadlock_threshold = 0;
    let mut sim = Simulator::new(header, Box::new(io::sink()), scenarios::factory).unwrap();
    sim.spawn_all().unwrap();
    assert!(sim.open_interval(&"1".repeat(64)).is_err());
    assert!(!sim.run(1).unwrap());
    sim.finalize("no_progress").unwrap();
    let t = read(sim.rows());
    replay::replay(&t, Mode::Strict, scenarios::factory).unwrap();
    assert!(
        t.rows
            .iter()
            .any(|r| r.what == "deadlock" && r.why == "no_progress")
    );
    assert!(progress::examine(&t).is_err());
}

#[test]
fn advance_past_observation_seals_it_but_does_not_extend_it() {
    let r = report("idle");
    let mut sim = Simulator::timed(
        scenarios::header("judge-idle").unwrap(),
        Box::new(io::sink()),
        scenarios::timed_factory,
    )
    .unwrap();
    sim.spawn_all().unwrap();
    sim.open_interval(r["case_sha256"].as_str().unwrap())
        .unwrap();
    sim.run(25).unwrap();
    sim.crash(NodeId(0)).unwrap();
    sim.finalize("horizon").unwrap();
    let extended = progress::examine(&read(sim.rows())).unwrap();
    for part in ["setup", "acquisition", "knowledge", "open_work"] {
        assert_eq!(r[part], extended[part], "{part}");
    }
    established(&extended);
    assert!(extended["interval"]["host_boundary"].is_number());
}

#[test]
fn historical_schedules_do_not_borrow_a_pre_recovery_leader() {
    for name in [
        "recover-62-timeout-50",
        "recover-61-timeout-50",
        "recover-62-timeout-51",
    ] {
        let r = report(name);
        established(&r);
        let old = &r["acquisition"]["candidates"][0];
        assert_eq!(old["epoch"]["owner"], 1);
        assert_eq!(old["eligible"], false);
        assert_eq!(r["acquisition"]["conclusion"], "violated");
        assert_eq!(r["knowledge"]["conclusion"], "violated");
        assert_eq!(r["knowledge"]["unknown_at_open"], json!([0]));
        assert_eq!(r["knowledge"]["targets"][0]["before_open"], true);
        assert_eq!(r["open_work"]["unknown"], json!([0]));
        assert_eq!(r["open_work"]["attempts"], json!([]));
    }
}

#[test]
fn completed_setup_is_not_interval_progress() {
    let r = report("healed");
    established(&r);
    assert_eq!(r["acquisition"]["conclusion"], "satisfied");
    assert_eq!(r["setup"]["work"]["status"], "setup_not_reached");
    assert_eq!(r["knowledge"]["observation"], "already_known");
    assert_eq!(r["knowledge"]["conclusion"], "not_requested");
    assert_eq!(r["knowledge"]["unknown_at_open"], json!([]));
    assert!(
        r["knowledge"]["targets"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["before_open"] == true)
    );
    let good = report("work");
    let broken = report("no-commit");
    for r in [&good, &broken] {
        established(r);
        assert_eq!(r["acquisition"]["conclusion"], "satisfied");
        assert_eq!(r["knowledge"]["unknown_at_open"], json!([0, 1, 2]));
    }
    assert_eq!(good["case"]["controls"], broken["case"]["controls"]);
    assert_eq!(good["knowledge"]["by"], broken["knowledge"]["by"]);
    assert_eq!(good["knowledge"]["conclusion"], "satisfied");
    assert_eq!(broken["knowledge"]["conclusion"], "violated");
    assert_eq!(broken["open_work"]["unknown"], json!([0, 1, 2]));
}

#[test]
fn only_effective_holds_fail_but_an_outside_send_need_not_arrive() {
    let r = report("short-holds");
    established(&r);
    assert_eq!(r["acquisition"]["conclusion"], "violated");
    let r = report("held-link");
    assert!(failure(&r, "directed_link")["blocked_advance"].is_number());
    let e = &failure(&r, "delivery")["evidence"];
    assert!(e["receipt"].is_null());
    assert!(e["deadline_evidence"].is_number());
    // Even an undeclared hold that expires at the next advance fails
    // script matching, not the link. Preserve the independently observed miss.
    let mut rows = capture("omit-send").rows;
    let mut hold = capture("short-holds")
        .rows
        .into_iter()
        .find(|r| r.what == "partition")
        .unwrap();
    hold.when = 8;
    hold.fields["until"] = json!(9);
    let at = rows.iter().position(|r| r.when == 9).unwrap();
    rows.insert(at, hold);
    renumber(&mut rows);
    let t = read(&rows);
    replay::timed(&t, Mode::Strict, scenarios::timed_factory).unwrap();
    let r = progress::examine(&t).unwrap();
    assert_eq!(r["setup"]["status"], "setup_not_reached");
    established(&r);
    assert_eq!(r["acquisition"]["conclusion"], "violated");
    let r = report("outside-held");
    let outside = &failure(&r, "outside_interference")["evidence"];
    assert_eq!(outside["from"], 2);
    assert!(outside["receipt"].is_null());
}

#[test]
fn refused_deadline_is_not_an_open_prefix() {
    let t = capture("refused-arm");
    let i = t.rows.len() - 2;
    let prefix = progress::examine(&read(&t.rows[..i])).unwrap();
    assert!(prefix.get("stop").is_none());
    assert_eq!(prefix["acquisition"]["conclusion"], "not_established");
    for n in [i + 1, i + 2] {
        let r = progress::examine(&read(&t.rows[..n])).unwrap();
        assert_eq!(r["stop"]["line"], i + 1);
        assert_eq!(r["stop"]["effect"], "schedule");
        assert_eq!(r["stop"]["reason"], "non_future_deadline");
        assert_eq!(r["stop"]["node"], 0);
        assert_eq!(r["acquisition"]["conclusion"], "stopped_by_inhabitant");
        assert_eq!(r["premises"]["status"], "not_established");
    }
}

#[test]
fn a_durable_vote_can_support_a_later_grant() {
    let r = report("repeat-vote");
    established(&r);
    assert_eq!(r["acquisition"]["conclusion"], "satisfied");
    let grant = &r["acquisition"]["candidates"][0]["epoch"]["votes"]["1"]["grant"];
    assert!(grant["vote_save"].as_u64().unwrap() < grant["request_dispatch"].as_u64().unwrap());
}

#[test]
fn unsupported_answer_preserves_host_facts_and_readable_prefix() {
    // This prefix is projection-valid, not a replayable answer.
    let mut t = capture("work");
    let i = t
        .rows
        .iter()
        .rposition(|r| r.what == "desire" && r.why == "send" && r.when <= 21)
        .unwrap();
    t.rows[i].fields["message"] = json!({"type":"unknown"});
    let r = progress::examine(&read(&t.rows[..=i])).unwrap();
    assert_eq!(r["protocol_error"]["line"], i + 1);
    assert!(!r["premises"]["deliveries"].as_array().unwrap().is_empty());
    assert_eq!(r["knowledge"]["targets"].as_array().unwrap().len(), 3);
    assert_eq!(r["knowledge"]["conclusion"], "invalid_evidence");
    assert_eq!(r["open_work"]["status"], "not_established");
}

#[test]
fn neither_reader_can_substitute_clean_death_for_a_full_answer_cut() -> quorum::Result<()> {
    for (name, at, client) in [
        ("R.pair.0000", 30, json!("x")),
        ("P.orphan.0000", 40, json!({"type":"propose","value":"v"})),
    ] {
        let native = scenarios::capture(name, Box::new(io::sink()))?;
        let cut = read(native.rows());
        let marker = cut.projection.interval.unwrap() - 1;
        let owner = NodeId(0);

        // Target one input too late. All three results still publish, but
        // the owner dies cleanly and another process gets the named input.
        let mut w = Simulator::timed(
            scenarios::header(name)?,
            Box::new(io::sink()),
            scenarios::timed_factory,
        )?;
        w.spawn_all()?;
        w.run(at)?;
        let client_id = w.next_input_id();
        w.arm_crash(owner, quorum::InputId(client_id.0 + 1), 3)?;
        let arm = w.crash_arm().unwrap();
        w.client_message(owner, client)?;
        w.crash(owner)?;
        w.open_interval(&cut.rows[marker].get::<String>("case_sha256")?)?;
        w.run(native.tick())?;
        w.finalize("horizon")?;
        w.check_projection()?;
        let clean = read(w.rows());
        for t in [&cut, &clean] {
            let r = replay::timed(t, Mode::Strict, scenarios::timed_factory)?;
            assert_eq!(r.uncertified_answers, 0);
            assert_eq!(r.tail, "finalized");
            assert!(t.projection.abandoned.is_empty());
        }

        // Every dispatch, result, marker and subsequent outcome is identical.
        assert_eq!(cut.rows.len(), clean.rows.len());
        let changed: Vec<_> = cut
            .rows
            .iter()
            .zip(&clean.rows)
            .filter(|(a, b)| a != b)
            .map(|(r, _)| r.what.as_str())
            .collect();
        assert_eq!(changed, ["arm_crash", "crash", "finalize"]);
        assert_eq!(clean.projection.overtaken_arm(), Some(arm));
        assert_eq!(
            cut.rows[marker - 1].fields["cut"]["input_id"],
            json!(client_id)
        );
        assert_eq!(cut.rows[marker - 1].fields["cut"]["completed_results"], 3);
        assert_eq!(clean.rows[marker - 1].fields["cut"], json!(null));
        assert_eq!(progress::examine(&cut)?["verdict"], "satisfied");
        let r = progress::examine(&clean)?;
        established(&r);
        assert_eq!(r["verdict"], "setup_not_reached");
        let setup = &r["setup"];
        assert_eq!(setup["status"], "setup_not_reached");
        let expected = json!([at, "crash", 0, 3]);
        let observed = json!([at, "crash", 0, null]);
        // Crash immediately precedes the marker; its one-based line is marker.
        if name == "R.pair.0000" {
            assert_eq!(setup["controls"][5], marker);
            assert_eq!(
                setup["failures"],
                json!([{"ordinal":6,"reason":"bench control","expected":expected,"observed":[marker,observed]}])
            );
        } else {
            assert_eq!(
                setup["faults"],
                json!([{"line":marker,"expected":expected,"actual":observed}])
            );
        }
    }
    Ok(())
}
