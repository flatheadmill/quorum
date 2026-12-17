//! First-slice integration gates. The negative cases below are projection
//! adversaries, not additional runs in the calibration denominator.
use quorum::{
    progress,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape, timed_paxos_account,
};
use serde_json::json;
use std::io;

const ORPHAN: &str = "P.orphan.0000";
const HIDDEN: &str = "P.hidden-one.0000";
const SPARSE: &str = "P.sparse.0000";
fn capture(name: &str) -> Tape {
    let w = scenarios::capture(name, Box::new(io::sink())).unwrap();
    w.check_projection().unwrap();
    Tape::read(&tape::encode(w.rows())).unwrap()
}

#[test]
fn the_three_frozen_boundaries_and_one_non_credit_queue() {
    for name in [ORPHAN, SPARSE, HIDDEN, "P.queue"] {
        let t = capture(name);
        let replay = replay::timed(&t, Mode::Strict, scenarios::timed_factory).unwrap();
        assert_eq!(replay.uncertified_answers, 0);
        assert_eq!(replay.tail, "finalized");
        let a = timed_paxos_account::examine(&t).unwrap();
        let r = progress::examine(&t).unwrap();
        assert_eq!(a["facts"]["fault"], json!(null));
        assert_eq!(
            r["scope"],
            if name == "P.queue" {
                "non_credit"
            } else {
                "matrix"
            }
        );
        assert_eq!(r["premises"]["status"], "established");
        assert_eq!(r["setup"]["status"], "established");
        assert_eq!(r["verdict"], "satisfied");
        assert_eq!(r["open_work"]["status"], "none");
        assert_eq!(r["trace"]["retries"], json!([]));
        let facts = &a["facts"];
        if name == HIDDEN {
            let transient = &facts["epochs"][0];
            assert_eq!(transient["ready"]["when"], 168);
            assert_eq!(transient["preemption"]["when"], 168);
            assert_eq!(transient["blocking"], json!(null));
            assert_eq!(transient["beats"].as_array().unwrap().len(), 2);
            assert_eq!(r["acquisition"]["candidates"][0]["continuous"], false);
            assert_eq!(r["acquisition"]["winner"]["when"], 179);
            assert_eq!(r["acquisition"]["ballot"], json!([6, 0]));
            assert_eq!(r["knowledge"]["conclusion"], "not_requested");
            let delivered = facts["packets"]
                .as_object()
                .unwrap()
                .values()
                .find(|p| p["send"] == transient["beats"][0][1])
                .unwrap();
            assert_eq!(delivered["delivered"]["when"], 169);
            continue;
        }
        let slot = if name == ORPHAN { 0 } else { 3 };
        let count = if name == "P.queue" { 4 } else { 1 };
        let items = r["knowledge"]["items"].as_array().unwrap();
        assert_eq!(items.len(), count);
        assert_eq!(r["setup"]["old_work"]["chosen_by_t0"], true);
        assert_eq!(r["acquisition"]["winner"]["when"], 62);
        for (i, item) in items.iter().enumerate() {
            assert_eq!(item["slot"], slot + i);
            let origin = &facts["clients"][slot + i];
            assert_eq!(item["origin"], *origin);
            let p = &item["attempts"][0];
            assert_eq!(p["adopted_from"].is_object(), i == 0);
            for (j, at) in [64, 65].into_iter().enumerate() {
                let k = &item["targets"][j]["commit"];
                assert_eq!(k["at"]["when"], at);
                assert_eq!(k["origin"], *origin);
                assert_eq!(k["at"]["node"], j + 1);
            }
        }
    }
}

#[test]
fn opening_and_early_knowledge_are_not_a_sealed_claim() {
    let t = capture(ORPHAN);
    for end in [
        t.projection.interval.unwrap(),
        t.rows.partition_point(|r| r.when <= 66),
        t.rows.len() - 1,
    ] {
        let prefix = Tape::read(&tape::encode(&t.rows[..end])).unwrap();
        let r = progress::examine(&prefix).unwrap();
        assert_eq!(r["verdict"], "not_established");
        assert_eq!(r["acquisition"]["conclusion"], "not_established");
        // Open work is a horizon observation. The final prefix already
        // seals that observation but still cannot establish the host tail.
        assert_eq!(
            r["open_work"]["status"],
            if end == t.rows.len() - 1 {
                "none"
            } else {
                "not_established"
            }
        );
        assert_eq!(r["premises"]["status"], "not_established");
    }
}

#[test]
fn testimony_owed_even_to_the_dead_is_not_a_host_debt() {
    let mut t = capture(SPARSE);
    let r = t
        .rows
        .iter()
        .find(|r| {
            r.what == "result"
                && r.why == "send"
                && r.when == 62
                && r.fields["to"] == 0
                && r.fields["message"]["type"] == "heartbeat"
        })
        .unwrap();
    let desire = r.fields["desire_id"].clone();
    let id = r.fields["message_id"].clone();
    let mut n = 0;
    for row in &mut t.rows {
        if row.fields.get("desire_id") == Some(&desire) || row.fields.get("message_id") == Some(&id)
        {
            row.fields.get_mut("message").unwrap()["type"] = json!("announce");
            n += 1;
        }
    }
    assert_eq!(n, 4); // desire, attempt, result and drop
    let altered = Tape::read(&tape::encode(&t.rows)).unwrap();
    let r = progress::examine(&altered).unwrap();
    assert_eq!(r["premises"]["status"], "established");
    assert_eq!(r["acquisition"]["conclusion"], "violated");
    assert!(
        r["trace"]["fault"]["reason"]
            .as_str()
            .unwrap()
            .contains("heartbeat")
    );
    assert!(replay::timed(&altered, Mode::Strict, scenarios::timed_factory).is_err());
}

#[test]
fn matching_nack_requires_publication_even_before_the_new_wake() {
    let mut t = capture(HIDDEN);
    let i = t
        .rows
        .iter()
        .position(|r| {
            r.what == "desire"
                && r.why == "schedule"
                && r.when == 168
                && r.fields["deadline"] == 177
        })
        .unwrap();
    t.rows[i].fields.insert("deadline".into(), json!(178));
    let prefix = Tape::read(&tape::encode(&t.rows[..=i])).unwrap();
    let a = timed_paxos_account::examine(&prefix).unwrap();
    assert_eq!(a["facts"]["fault"]["line"], i + 1);
    assert!(
        a["facts"]["fault"]["reason"]
            .as_str()
            .unwrap()
            .contains("177")
    );
}

// Names, roles and declaration bytes only. This gate executes no inhabitant.
#[test]
fn colocated_declarations_are_disjoint_and_use_three_voters() {
    let mut names = std::collections::BTreeSet::new();
    let mut counts = [0; 3];
    for row in include_str!("../src/paxos_time/first-b.jsonl")
        .lines()
        .chain(include_str!("../src/paxos_time/colocated-b.jsonl").lines())
    {
        let c = serde_json::from_str::<serde_json::Value>(row).unwrap();
        let id = c["id"].as_str().unwrap();
        assert!(names.insert(id.to_string()));
        let h = scenarios::header(id).unwrap();
        assert_eq!(h.schema, 3);
        assert_eq!(
            json!([h.world.base_latency, h.world.jitter, h.seed]),
            c["network"]
        );
        match c["family"].as_str().unwrap() {
            "P.cold" => counts[0] += 1,
            "P.failover" => counts[1] += 1,
            "P.orphan" => counts[2] += 1,
            "P.sparse" | "P.hidden-one" => continue,
            other => panic!("unexpected family {other}"),
        }
        assert_eq!(h.nodes.len(), 3);
        for n in h.nodes {
            for role in ["acceptors", "proposers", "learners"] {
                assert_eq!(n.config[role], json!([0, 1, 2]));
            }
        }
    }
    assert_eq!(counts, [16, 32, 8]);
    assert_eq!(names.len(), 58);
}

#[test]
fn ordinary_colocated_authority_does_not_require_work() {
    for name in scenarios::names().filter(|n| {
        ["P.cold.", "P.failover.", "P.orphan."]
            .iter()
            .any(|stem| n.starts_with(stem))
    }) {
        let t = capture(name);
        let r = progress::examine(&t).unwrap();
        assert_eq!(r["verdict"], "satisfied", "{name}");
        let cold = name.starts_with("P.cold.");
        let orphan = name.starts_with("P.orphan.");
        let s = r["case"]["s"].as_u64().unwrap();
        assert_eq!(r["acquisition"]["by"], if cold { 16 } else { s + 30 });
        assert_eq!(r["acquisition"]["winner"]["node"], if cold { 0 } else { 1 });
        assert_eq!(r["trace"]["retries"], json!([]));
        assert_eq!(r["open_work"]["status"], "none");
        if cold {
            let pause = r["case"]["script"]["pause"] == 0;
            assert_eq!(r["trace"]["first_wake"]["due"], 9);
            assert_eq!(r["trace"]["first_wake"]["when"], if pause { 10 } else { 9 });
            assert_eq!(r["premises"]["pause_lines"].is_array(), pause);
        } else {
            let contacts = r["setup"]["contacts"].as_array().unwrap();
            assert_eq!(contacts.len(), 2);
            for contact in contacts {
                assert!((s - 7..=s + 3).contains(&contact["when"].as_u64().unwrap()));
            }
            assert_eq!(
                r["setup"]["cuts"].as_array().unwrap().len(),
                usize::from(orphan)
            );
        }
        if orphan {
            assert_eq!(r["knowledge"]["conclusion"], "satisfied");
            assert_eq!(r["knowledge"]["by"], 79);
            assert_eq!(
                r["setup"]["old_work"]["support_by_t0"]
                    .as_array()
                    .unwrap()
                    .len(),
                2
            );
        } else {
            assert_eq!(r["knowledge"]["conclusion"], "not_requested");
            assert_eq!(r["knowledge"]["items"], json!([]));
            assert!(
                !t.rows
                    .iter()
                    .any(|x| x.what == "external" || x.why == "commit")
            );
        }
    }
}

#[test]
fn absent_quorum_and_no_start_arms_have_opposite_causes() {
    for name in ["P.availability", "P.broken-start"] {
        let t = capture(name);
        let r = progress::examine(&t).unwrap();
        assert_eq!(r["scope"], "supplement");
        assert_eq!(r["supplement"]["verified"], true);
        assert_eq!(r["open_work"]["status"], "none");
        assert_eq!(r["acquisition"]["candidates"], json!([]));
        assert_eq!(
            replay::timed(&t, Mode::Strict, scenarios::timed_factory)
                .unwrap()
                .uncertified_answers,
            0
        );
        if name == "P.availability" {
            assert_eq!(r["premises"]["failures"][0]["kind"], "no_majority");
            assert_eq!(r["acquisition"]["conclusion"], "no_conclusion");
            assert_eq!(r["trace"]["reservations"].as_array().unwrap().len(), 1);
            assert!(r["trace"]["fault"].is_null());
        } else {
            assert_eq!(r["premises"]["status"], "established");
            assert_eq!(r["premises"]["wakes"], 0);
            assert_eq!(r["trace"]["empty_answers"].as_array().unwrap().len(), 3);
            assert_eq!(r["trace"]["publications"], json!([]));
            assert!(
                r["trace"]["fault"]["reason"]
                    .as_str()
                    .unwrap()
                    .contains("Schedule")
            );
            assert_eq!(r["acquisition"]["conclusion"], "violated");
            assert_eq!(r["acquisition"]["by"], 16);
        }
        let p = Tape::read(&tape::encode(&t.rows[..t.rows.len() - 1])).unwrap();
        assert_eq!(
            progress::examine(&p).unwrap()["supplement"]["verified"],
            false
        );
    }
}

#[test]
fn exchanging_healthy_and_broken_headers_cannot_supply_a_missing_witness() {
    let healthy = capture("P.cold.0000");
    let broken = capture("P.broken-start");
    for (source, target) in [(&healthy, &broken), (&broken, &healthy)] {
        let mut rows = source.rows.clone();
        rows[0] = target.rows[0].clone();
        let i = source.projection.interval.unwrap() - 1;
        rows[i].fields = target.rows[target.projection.interval.unwrap() - 1]
            .fields
            .clone();
        let swapped = Tape::read(&tape::encode(&rows)).unwrap();
        let r = progress::examine(&swapped).unwrap();
        assert_eq!(r["premises"]["status"], "established");
        if r["scope"] == "matrix" {
            assert_eq!(r["acquisition"]["conclusion"], "violated");
            assert_eq!(r["verdict"], "outcome_miss");
        } else {
            assert_eq!(r["supplement"]["verified"], false);
            assert_eq!(r["verdict"], "supplement_miss");
        }
        assert!(replay::timed(&swapped, Mode::Strict, scenarios::timed_factory).is_err());
    }
}

#[test]
fn split_declarations_are_disjoint_and_bind_learner_roles() {
    let mut ids = std::collections::BTreeSet::new();
    let mut counts = [0; 3];
    for row in include_str!("../src/paxos_time/split-b.jsonl").lines() {
        let cell: serde_json::Value = serde_json::from_str(row).unwrap();
        let name = cell["id"].as_str().unwrap();
        assert!(ids.insert(name.to_string()));
        let h = scenarios::header(name).unwrap();
        assert_eq!(h.nodes.len(), 6);
        let learners = match cell["family"].as_str().unwrap() {
            "P.hidden-two" => {
                counts[1] += 1;
                json!([0, 1])
            }
            "P.dead-campaigner" => {
                counts[0] += 1;
                json!([0, 1, 2])
            }
            "P.nack-first" => {
                counts[2] += 1;
                json!([0, 1, 2])
            }
            other => panic!("unexpected split case {other}"),
        };
        assert_eq!(
            json!([h.world.base_latency, h.world.jitter, h.seed]),
            cell["network"]
        );
        for node in h.nodes {
            assert_eq!(node.config["proposers"], json!([0, 1, 2]));
            assert_eq!(node.config["acceptors"], json!([3, 4, 5]));
            assert_eq!(node.config["learners"], learners);
        }
    }
    assert_eq!(counts, [24, 1, 1]);
    assert_eq!(ids.len(), 26);
}
#[test]
fn dead_campaigner_offsets_are_from_the_cited_cut_never_the_winner() {
    for name in scenarios::names().filter(|n| n.starts_with("P.dead-campaigner.")) {
        let t = capture(name);
        let r = progress::examine(&t).unwrap();
        assert_eq!(r["verdict"], "satisfied", "{name}");
        let anchor = &r["anchor"];
        let c = anchor["when"].as_u64().unwrap();
        assert!((53..=63).contains(&c));
        let cut = &r["setup"]["cuts"][0];
        let count = r["case"]["script"]["cut"].as_u64().unwrap() as usize;
        assert_eq!(cut["crash"], anchor["line"]);
        assert_eq!(cut["results"].as_array().unwrap().len(), count);
        assert_eq!(cut["abandoned"], 7 - count);
        assert_eq!(r["setup"]["campaign"]["first_wake"], cut["dispatch"]);
        assert_eq!(r["interval"]["drain_by"], c + 3);
        assert_eq!(r["interval"]["outcomes_through"], c + 131);
        assert_eq!(r["interval"]["host_through"], c + 134);
        assert_eq!(r["acquisition"]["by"], c + 41);
        assert_eq!(r["acquisition"]["ballot"], json!([1, 2]));
        assert_eq!(r["trace"]["hidden"], 0);
        let tail = t.rows.partition_point(|x| x.when <= c + 131);
        let p = Tape::read(&tape::encode(&t.rows[..tail])).unwrap();
        assert_eq!(progress::examine(&p).unwrap()["verdict"], "not_established");
    }
}

#[test]
fn a_missed_arm_then_a_clean_crash_is_not_a_campaign_cut() -> quorum::Result<()> {
    use quorum::{InputId, NodeId, Simulator};

    let name = "P.dead-campaigner.0000";
    let native = capture(name);
    let good = progress::examine(&native)?;
    assert_eq!(good["verdict"], "satisfied");
    let wake = InputId(38);
    assert_eq!(good["anchor"]["when"], 60);
    assert_eq!(good["anchor"]["input"], json!(wake));
    assert_eq!(good["anchor"]["completed"], 3);
    assert_eq!(native.projection.abandoned[&wake].len(), 4);
    let marker = &native.rows[native.projection.interval.unwrap() - 1];

    // One input early: the last heartbeat at 40 goes to 2, not 1.
    // The same Wake still runs at 60; let it finish, then kill 1.
    let mut w = Simulator::timed(
        scenarios::header(name)?,
        Box::new(io::sink()),
        scenarios::timed_factory,
    )?;
    w.spawn_all()?;
    w.run(39)?;
    w.arm_crash(NodeId(1), InputId(37), 3)?;
    let arm = w.crash_arm().unwrap();
    w.run(40)?;
    w.crash(NodeId(0))?;
    assert_eq!(w.check_projection()?.overtaken_arm(), Some(arm));
    w.run(60)?;
    w.crash(NodeId(1))?;
    w.open_interval(&marker.get::<String>("case_sha256")?)?;
    w.run(60 + 134)?;
    w.finalize("horizon")?;
    w.check_projection()?;
    let twin = Tape::read(&tape::encode(w.rows()))?;
    for t in [&native, &twin] {
        let report = replay::timed(t, Mode::Strict, scenarios::timed_factory)?;
        assert_eq!(report.uncertified_answers, 0);
        assert_eq!(report.tail, "finalized");
    }
    let p = &twin.projection;
    assert_eq!(p.overtaken_arm(), Some(arm));
    assert_eq!(p.timed_inputs[&arm.input_id].to, NodeId(2));
    assert_eq!(p.timed_inputs[&wake], native.projection.timed_inputs[&wake]);
    assert_eq!(p.timed_inputs[&wake].event, quorum::time::Event::Wake);
    assert_eq!(p.timed_inputs[&wake].to, NodeId(1));
    assert_eq!(
        p.answers[&wake].desires,
        native.projection.answers[&wake].desires
    );
    assert_eq!(
        p.answers[&wake].schedule,
        native.projection.answers[&wake].schedule
    );
    assert!(p.abandoned.is_empty());
    let at = p.interval.unwrap();
    assert_eq!(twin.rows[at - 1].fields, marker.fields);
    let crash = &twin.rows[at - 2];
    assert_eq!((crash.what.as_str(), crash.when), ("crash", 60));
    assert_eq!(crash.get::<NodeId>("node")?, NodeId(1));
    assert_eq!(crash.fields["cut"], json!(null));
    assert_eq!(twin.rows[at - 1].when, marker.when);

    let r = progress::examine(&twin)?;
    assert_eq!(r["setup"]["marker"], at);
    assert_eq!(r["setup"]["status"], "setup_not_reached");
    assert_eq!(r["setup"]["reason"], "missing campaign cut of 1");
    assert_eq!(r["verdict"], "setup_not_reached");
    assert!(r.get("anchor").is_none());
    assert_eq!(r["acquisition"]["conclusion"], "not_established");
    Ok(())
}

#[test]
fn the_nack_dispatch_not_the_announcement_spends_grace() {
    let t = capture("P.nack-first.0000");
    let r = progress::examine(&t).unwrap();
    assert_eq!(r["verdict"], "satisfied");
    let order = &r["trace"]["arrival_order"];
    assert_eq!(order["checked"], true);
    assert_eq!(order["high_prepare"]["when"], 21);
    assert_eq!(order["low_prepare"]["when"], 21);
    assert_eq!(order["nack"]["when"], 22);
    assert_eq!(order["announcement"]["when"], 23);
    let arms = order["grace_results"].as_array().unwrap();
    assert_eq!(arms.len(), 1);
    let arm = &t.rows[arms[0].as_u64().unwrap() as usize - 1];
    assert_eq!(arm.fields["parent_input_id"], order["nack"]["input"]);
    assert_eq!(arm.fields["deadline"], 42);
    assert_eq!(r["acquisition"]["by"], 27);
}

#[test]
fn churn_declarations_bind_original_fires_without_naming_a_winner() {
    let mut count = 0;
    for row in include_str!("../src/paxos_time/churn-b.jsonl").lines() {
        let c: serde_json::Value = serde_json::from_str(row).unwrap();
        let id = format!("P.churn.{count:04}");
        let s = 14 - count / 24;
        let pause = [None, Some(1), Some(2)][(count / 8) % 3];
        let f1 = s + 20;
        assert_eq!(c["id"], id);
        assert_eq!(c["s"], s);
        assert_eq!(c["t0"], s);
        assert_eq!(
            c["script"],
            json!({"expect_group":"all-serve","fires":[f1,31],"pause":pause})
        );
        assert_eq!(c["expect"]["acquisition"], f1.max(31) + 7);
        let h = scenarios::header(&id).unwrap();
        assert_eq!(
            json!([h.world.base_latency, h.world.jitter, h.seed]),
            c["network"]
        );
        assert_eq!(h.nodes.len(), 3);
        for n in h.nodes {
            for role in ["acceptors", "proposers", "learners"] {
                assert_eq!(n.config[role], json!([0, 1, 2]));
            }
        }
        count += 1;
    }
    assert_eq!(count, 168);
}

#[test]
fn a_pause_is_not_a_launch_or_an_entitlement_to_a_late_wake() {
    for (id, due, heard) in [("P.churn.0008", 34, 32), ("P.churn.0080", 31, 32)] {
        let t = capture(id);
        let r = progress::examine(&t).unwrap();
        assert_eq!(r["verdict"], "satisfied");
        let p = &r["premises"]["pause_lines"];
        let at = |v: &serde_json::Value| &t.rows[v.as_u64().unwrap() as usize - 1];
        assert_eq!(at(&p[0]).when, due - 1);
        assert_eq!(at(&p[1]).when, due);
        let x = &r["trace"]["contenders"][0];
        assert_eq!(x["due"], due);
        assert_eq!(x["selection"], due + 1);
        assert_eq!(x["action"], "superseded");
        assert!(x["wake"].is_null());
        assert_eq!(x["reservations"], json!([]));
        let arrivals = &x["deliveries"];
        assert_eq!(arrivals[0]["when"], heard);
        assert_eq!(arrivals[0]["message"]["type"], "announce");
        assert_eq!(at(&arrivals[0]["schedule"]).fields["deadline"], heard + 20);
        assert_eq!(arrivals[1]["message"]["type"], "prepare");
        assert!(arrivals[1]["schedule"].is_null());
        if due == 34 {
            assert_eq!(arrivals[2]["message"]["type"], "heartbeat");
            assert_eq!(arrivals[2]["when"], 35);
            assert_eq!(arrivals[2]["deadline"], 55);
        }
    }
}

#[test]
fn the_same_deadlines_can_produce_two_launches_or_either_owner() {
    for (id, launches, owner) in [
        ("P.churn.0072", 2, 2),
        ("P.churn.0080", 1, 2),
        ("P.churn.0088", 1, 1),
    ] {
        let t = capture(id);
        let r = progress::examine(&t).unwrap();
        assert_eq!(r["verdict"], "satisfied");
        assert_eq!(r["case"]["script"]["fires"], json!([31, 31]));
        assert_eq!(r["acquisition"]["by"], 38);
        assert_eq!(r["acquisition"]["winner"]["node"], owner);
        assert_eq!(
            r["trace"]["reservations"].as_array().unwrap().len(),
            launches
        );
        assert_eq!(
            r["trace"]["local_preemptions"].as_array().unwrap().len(),
            launches - 1
        );
        let end = t.rows.partition_point(|r| r.when <= 150);
        let prefix = Tape::read(&tape::encode(&t.rows[..end])).unwrap();
        let early = progress::examine(&prefix).unwrap();
        assert_eq!(early["verdict"], "not_established");
        assert!(early["acquisition"]["winner"].is_null());
    }
}

#[test]
fn immediate_declarations_pair_each_healthy_race_exactly_once() {
    let healthy = include_str!("../src/paxos_time/churn-b.jsonl").lines();
    let immediate = include_str!("../src/paxos_time/immediate-b.jsonl").lines();
    assert_eq!(healthy.clone().count(), 168);
    assert_eq!(immediate.clone().count(), 168);
    for (a, b) in healthy.zip(immediate) {
        let expected = a
            .replace("P.churn", "P.immediate")
            .replace("all-serve", "at-least-one-miss");
        assert_eq!(b, expected);
        let c = serde_json::from_str::<serde_json::Value>(b).unwrap();
        let h = scenarios::header(c["id"].as_str().unwrap()).unwrap();
        assert_eq!(
            json!([h.world.base_latency, h.world.jitter, h.seed]),
            c["network"]
        );
        for n in h.nodes {
            assert_eq!(n.config["immediate"], true);
            for role in ["proposers", "acceptors", "learners"] {
                assert_eq!(n.config[role], json!([0, 1, 2]));
            }
        }
    }
}

#[test]
fn missing_idle_grace_does_not_suppress_queued_contact_or_force_a_miss() {
    let t = capture("P.immediate.0008");
    let r = progress::examine(&t).unwrap();
    let d = &r["diagnostic"];
    assert_eq!(d["result"], "hit");
    assert!(d["first_failed_obligation"].is_null());
    assert_eq!(r["acquisition"]["winner"]["when"], 33);
    let first = &r["trace"]["first_timer_change"];
    assert_eq!(first["dispatch"]["when"], 32);
    assert_eq!(first["healthy_deadline"], 52);
    assert!(first["schedule"].is_null());
    let x = &r["trace"]["contenders"][0];
    assert_eq!(x["action"], "superseded");
    let arrivals = &x["deliveries"];
    assert!(arrivals[1]["schedule"].is_null());
    assert_eq!(arrivals[2]["deadline"], 55);
    assert_eq!(r["open_work"]["status"], "none");
}

#[test]
fn a_race_can_miss_under_timely_service_without_a_single_retry() {
    let t = capture("P.immediate.0072");
    let r = progress::examine(&t).unwrap();
    assert_eq!(r["premises"]["status"], "established");
    assert_eq!(r["trace"]["first_timer_change"]["deadline"], 33);
    assert_eq!(r["trace"]["retries"], json!([]));
    assert_eq!(r["diagnostic"]["result"], "miss");
    assert_eq!(r["acquisition"]["conclusion"], "violated");
    assert_eq!(
        r["diagnostic"]["first_failed_obligation"]["kind"],
        "launch_budget"
    );
    assert!(r["diagnostic"]["acquisition_failure_line"].is_number());
    assert!(
        !r["diagnostic"]["transient_ready"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(r["open_work"]["status"], "none");
    let end = t.rows.partition_point(|r| r.when <= 150);
    let early = Tape::read(&tape::encode(&t.rows[..end])).unwrap();
    assert_eq!(
        progress::examine(&early).unwrap()["diagnostic"]["result"],
        "not_established"
    );
}

#[test]
fn a_dialect_mismatch_is_not_a_diagnostic_acquisition_miss() {
    for suffix in ["0008", "0072"] {
        let healthy = capture(&format!("P.churn.{suffix}"));
        let mutant = capture(&format!("P.immediate.{suffix}"));
        for (source, target) in [(&healthy, &mutant), (&mutant, &healthy)] {
            let mut rows = source.rows.clone();
            rows[0] = target.rows[0].clone();
            let i = source.projection.interval.unwrap() - 1;
            rows[i] = target.rows[i].clone();
            let swapped = Tape::read(&tape::encode(&rows)).unwrap();
            let r = progress::examine(&swapped).unwrap();
            assert_eq!(r["premises"]["status"], "established");
            assert!(r["trace"]["fault"].is_object());
            if r["case"]["family"] == "P.immediate" {
                assert_eq!(r["verdict"], "not_established");
                assert_eq!(r["diagnostic"]["result"], "not_established");
            } else {
                assert_eq!(r["verdict"], "outcome_miss");
            }
            assert!(replay::timed(&swapped, Mode::Strict, scenarios::timed_factory).is_err());
        }
    }
}

#[test]
fn return_pairs_cover_the_eight_unpaused_networks_outside_the_matrix() {
    let cold: Vec<_> = include_str!("../src/paxos_time/colocated-b.jsonl")
        .lines()
        .map(|r| serde_json::from_str::<serde_json::Value>(r).unwrap())
        .filter(|r| r["family"] == "P.cold" && r["script"]["pause"].is_null())
        .collect();
    let rows = include_str!("../src/paxos_time/return.jsonl").lines();
    assert_eq!(cold.len(), 8);
    assert_eq!(rows.clone().count(), 16);
    for (i, row) in rows.enumerate() {
        let c = serde_json::from_str::<serde_json::Value>(row).unwrap();
        assert_eq!(c["id"], format!("P.return.{i:04}"));
        let h = scenarios::header(c["id"].as_str().unwrap()).unwrap();
        assert_eq!(
            json!([h.world.base_latency, h.world.jitter, h.seed]),
            cold[i / 2]["network"]
        );
        assert_eq!(
            c["script"]["cuts"],
            if i % 2 == 0 {
                json!([9])
            } else {
                json!([9, 18])
            }
        );
        assert_eq!(c["s"], 40);
        assert_eq!(c["t0"], 43);
        assert_eq!(c["horizon"], 168);
    }
}

#[test]
fn return_continuity_is_not_fresh_authority_and_needs_the_host_tail() {
    for (name, high) in [("P.return.0000", false), ("P.return.0001", true)] {
        let t = capture(name);
        let r = progress::examine(&t).unwrap();
        assert_eq!(r["scope"], "supplement");
        assert_eq!(r["verdict"], "supplement_verified");
        assert_eq!(r["setup"]["incumbent"]["ballot"], json!([1, 1]));
        assert_eq!(
            r["setup"]["incumbent"]["quorum"].as_array().unwrap().len(),
            2
        );
        assert_eq!(r["setup"]["returning"]["checked"], true);
        let marker = r["interval"]["marker"].as_u64().unwrap();
        assert!(r["setup"]["incumbent"]["ready"]["line"].as_u64().unwrap() < marker);
        assert_eq!(r["interval"]["drain_by"], 43);
        assert_eq!(r["trace"]["incumbent_retired"], high);
        assert_eq!(r["knowledge"]["conclusion"], "not_requested");
        assert_eq!(r["open_work"]["status"], "none");
        if high {
            assert_eq!(r["continuity"]["conclusion"], "not_requested");
            assert_eq!(r["acquisition"]["ballot"], json!([3, 0]));
            assert_eq!(r["acquisition"]["by"], 56);
            assert!(r["acquisition"]["winner"]["line"].as_u64().unwrap() > marker);
        } else {
            assert_eq!(r["acquisition"]["conclusion"], "not_requested");
            assert!(r["acquisition"]["winner"].is_null());
            assert_eq!(
                r["continuity"]["epoch"]["ready"],
                r["setup"]["incumbent"]["ready"]
            );
            assert_eq!(r["continuity"]["contact_by"], 47);
            assert_eq!(r["continuity"]["timely"], true);
        }
        for n in [marker as usize, t.rows.len() - 1] {
            let prefix = Tape::read(&tape::encode(&t.rows[..n])).unwrap();
            let part = progress::examine(&prefix).unwrap();
            assert_eq!(part["verdict"], "not_established");
            assert_eq!(part["supplement"]["verified"], false);
        }
    }
}

#[test]
fn two_recoveries_do_not_buy_a_second_attempt() {
    let t = capture("P.retry");
    let r = progress::examine(&t).unwrap();
    assert_eq!(r["scope"], "supplement");
    assert_eq!(r["verdict"], "supplement_verified");
    assert_eq!(r["trace"]["reservations"], json!([[1, 0]]));
    let first = &r["acquisition"];
    let second = &r["phase_two"];
    for (phase, opening, due, by, through) in [(first, 11, 17, 19, 22), (second, 22, 28, 30, 53)] {
        assert_eq!(phase["conclusion"], "satisfied");
        assert_eq!(phase["premises"]["status"], "established");
        assert_eq!(phase["setup"]["empty_backlog"], true);
        assert_eq!(phase["starts_at"], opening);
        assert_eq!(phase["host_through"], through);
        assert_eq!(phase["retry"]["due"], due);
        assert_eq!(phase["retry"]["status"], "retransmitted");
        assert_eq!(phase["by"], by);
        assert_eq!(phase["same_attempt"], true);
        let votes = phase["observed_chains"].as_array().unwrap();
        assert_eq!(votes.len(), 3);
        assert_eq!(votes[0]["voter"], 3);
        assert_eq!(votes[0]["when"], opening);
        assert_eq!(votes[1]["voter"], 4);
        assert_eq!(votes[1]["when"], by);
        assert!(votes[0]["dispatch"].as_u64().unwrap() < phase["opening"].as_u64().unwrap());
        assert!(votes[1]["request"].as_u64().unwrap() > phase["opening"].as_u64().unwrap());
    }
    assert_eq!(first["quorum"]["beats"], json!([]));
    assert_eq!(first["at_close"]["settled"], true);
    for (i, tick) in [30, 31, 31].into_iter().enumerate() {
        let target = &r["knowledge"]["targets"][i];
        assert_eq!(target["certified"], true);
        assert_eq!(target["when"], tick);
    }
    assert_eq!(r["open_work"]["status"], "none");
    // The first tail is complete at advance 23. The second is still owed.
    let end = t.rows.iter().position(|e| e.when == 23).unwrap() + 1;
    for n in [end, t.rows.len() - 1] {
        let prefix = Tape::read(&tape::encode(&t.rows[..n])).unwrap();
        let p = progress::examine(&prefix).unwrap();
        assert_eq!(p["acquisition"]["conclusion"], "satisfied");
        assert_eq!(p["verdict"], "not_established");
        assert_eq!(p["supplement"]["verified"], false);
    }
}

#[test]
fn release_preserves_admission_order_and_only_the_new_votes_complete() {
    let t = capture("P.heal");
    let r = progress::examine(&t).unwrap();
    assert_eq!(r["verdict"], "supplement_verified");
    let release = &r["setup"]["release"];
    assert_eq!(release["ready"]["ready"]["when"], 34);
    assert_eq!(release["in_admission_order"], true);
    let replies = release["voter_5"].as_array().unwrap();
    assert_eq!(replies.len(), 4);
    for (r, (kind, request, tick)) in replies.iter().zip([
        ("promise", 9, 10),
        ("accepted", 12, 13),
        ("nack", 21, 22),
        ("promise", 32, 33),
    ]) {
        let proof = &r["proof"];
        assert_eq!(proof["request"]["send"]["when"], request);
        assert_eq!(proof["reply"]["send"]["when"], tick);
        assert_eq!(proof["reply"]["message"]["type"], kind);
        assert_eq!(proof["reply"]["delivered"]["when"], 35);
        assert_eq!(r["empty_answer"], true);
        assert_eq!(r["duties_unchanged"], true);
    }
    assert_eq!(replies[2]["proof"]["request"]["message"]["slot"], 1);
    assert_eq!(replies[3]["proof"]["ballot"], json!([2, 0]));
    assert_eq!(release["pending"].as_array().unwrap().len(), 3);
    assert_eq!(r["interval"]["drain_by"], 36);
    assert_eq!(r["interval"]["host_through"], 103);
    assert_eq!(r["acquisition"]["kind"], "continuing");
    assert_eq!(r["knowledge"]["conclusion"], "not_requested");
    let open = &r["open_work"];
    assert_eq!(open["historical"]["origin"]["value"], "interrupted");
    assert_eq!(open["preempted"]["when"], 23);
    assert_eq!(open["reissued"], json!([]));
    assert_eq!(
        open["current"]["learned"],
        open["current"]["votes"]["4"]["dispatch"]
    );
    assert_eq!(open["current"]["learned"]["when"], 36);
    assert_eq!(open["status"], "none");
}

#[test]
fn the_held_accepted_cannot_overtake_the_earlier_promise() {
    // Projection adversary: exchange only the two arrival envelopes.
    let mut t = capture("P.heal");
    let held: Vec<_> = t
        .rows
        .iter()
        .enumerate()
        .filter(|(_, r)| {
            r.when == 35 && r.what == "arrive" && r.fields["from"] == 5 && r.fields["to"] == 0
        })
        .map(|(i, _)| i)
        .collect();
    assert_eq!(held.len(), 4);
    let (left, right) = t.rows.split_at_mut(held[1]);
    std::mem::swap(&mut left[held[0]].fields, &mut right[0].fields);
    let error = Tape::read(&tape::encode(&t.rows)).err().unwrap();
    assert!(
        error.contains("frozen ready queue must drain in order"),
        "{error}"
    );
}

#[test]
fn a_missed_chosen_needs_a_new_campaign_not_just_a_restart() {
    let t = capture("P.heal.learner");
    let r = progress::examine(&t).unwrap();
    assert_eq!(r["verdict"], "supplement_verified");
    let limit = &r["setup"]["absence"];
    assert_eq!(limit["no_commit_at_2"], true);
    assert_eq!(limit["no_new_campaign"], true);
    assert_eq!(limit["through"], 40);
    assert_eq!(limit["contacts"].as_array().unwrap().len(), 2);
    assert_eq!(r["interval"]["drain_by"], 43);
    assert_eq!(r["interval"]["host_through"], 174);
    assert_eq!(r["acquisition"]["by"], 70);
    assert_eq!(r["acquisition"]["ballot"], json!([1, 1]));
    let k = &r["knowledge"];
    assert_eq!(k["by"], 79);
    for (i, (life, when)) in [(0, 15), (1, 65)].into_iter().enumerate() {
        let at = &k["targets"][i]["commit"]["at"];
        assert_eq!(at["node"], i + 1);
        assert_eq!(at["life"], life);
        assert_eq!(at["when"], when);
    }
    assert_eq!(r["open_work"]["status"], "none");
}

#[test]
fn the_release_and_even_the_commits_do_not_seal_the_host_tail() {
    for name in ["P.heal", "P.heal.learner"] {
        let t = capture(name);
        for n in [t.projection.interval.unwrap(), t.rows.len() - 1] {
            let part = Tape::read(&tape::encode(&t.rows[..n])).unwrap();
            let r = progress::examine(&part).unwrap();
            assert_eq!(r["verdict"], "not_established");
            assert_eq!(r["supplement"]["verified"], false);
        }
    }
}

// Off-script probes. Change one bench action, not the policy or the
// declared link delays. Both require a complete, strictly replayable tape.
fn extra_hold(name: &str, at: u64, duration: u64) -> quorum::Result<(Tape, usize)> {
    use quorum::{NodeId, Simulator};

    let native = capture(name);
    let marker = native.projection.interval.unwrap();
    let mut w = Simulator::timed(
        scenarios::header(name)?,
        Box::new(io::sink()),
        scenarios::timed_factory,
    )?;
    w.spawn_all()?;
    let (from, to, end) = match name {
        "P.heal.learner" => {
            w.crash(NodeId(2))?;
            w.run(12)?;
            w.client_message(NodeId(0), json!({"type":"propose","value":"v"}))?;
            w.run(20)?;
            w.recover(NodeId(2))?;
            w.run(40)?;
            w.crash(NodeId(0))?;
            (5, 4, 174)
        }
        "P.cold.0001" => (0, 1, 131),
        _ => unreachable!(),
    };
    w.open_interval(&native.rows[marker - 1].get::<String>("case_sha256")?)?;
    w.run(at)?;
    assert_eq!(w.rows(), &native.rows[..w.rows().len()]);
    w.partition(NodeId(from), NodeId(to), duration)?;
    let control = w.rows().len();
    w.run(end)?;
    w.finalize("horizon")?;
    let t = Tape::read(&tape::encode(w.rows()))?;
    let replay = replay::timed(&t, Mode::Strict, scenarios::timed_factory)?;
    assert_eq!(replay.uncertified_answers, 0);
    Ok((t, control))
}

#[test]
fn link_control_is_charged_at_its_start_but_must_reach_an_advance() -> quorum::Result<()> {
    // The silent voter edge has no delivery debt. A two-tick hold at
    // 171 is effective at 172; a one-tick hold expires at that advance.
    for (start, duration) in [(171, 2), (172, 2), (171, 1)] {
        let (t, control) = extra_hold("P.heal.learner", start, duration)?;
        let r = progress::examine(&t)?;
        let host = &r["premises"];
        assert_eq!(r["interval"]["outcomes_through"], 171);
        assert_eq!(r["interval"]["host_through"], 174);
        assert_eq!(host["through_line"], t.rows.len());
        assert_eq!(r["setup"]["status"], "setup_not_reached");
        assert_eq!(r["supplement"]["verified"], false);
        if (start, duration) == (171, 2) {
            assert_eq!(host["status"], "failed");
            assert_eq!(
                host["failures"],
                json!([{"kind":"directed_link","from":5,"to":4,
                "until":173,"line":control,"blocked_advance":control+1}])
            );
            assert_eq!(r["verdict"], "no_conclusion");
        } else {
            assert_eq!(
                host["status"], "established",
                "hold at {start} for {duration}"
            );
            assert_eq!(r["verdict"], "setup_not_reached");
        }
    }
    Ok(())
}

#[test]
fn link_control_in_the_tail_still_owes_delivery_for_an_earlier_send() -> quorum::Result<()> {
    // This three-tick network really has a Send in flight at 128.
    // The hold at 129 defers its dispatch from 130 to 131.
    let (t, _) = extra_hold("P.cold.0001", 129, 2)?;
    let r = progress::examine(&t)?;
    assert_eq!(r["interval"]["outcomes_through"], 128);
    assert_eq!(r["premises"]["through_line"], t.rows.len());
    let failures = r["premises"]["failures"].as_array().unwrap();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0]["kind"], "delivery");
    let d = &failures[0]["evidence"];
    assert_eq!(d["from"], 0);
    assert_eq!(d["to"], 1);
    assert_eq!(t.rows[d["send"].as_u64().unwrap() as usize - 1].when, 127);
    assert_eq!(d["by"], 130);
    assert_eq!(d["received_at"], 131);
    assert_eq!(r["verdict"], "no_conclusion");
    Ok(())
}

fn exhaustion_clients(next_life_at: Option<u64>) -> quorum::Result<Tape> {
    use quorum::{NodeId, Simulator};

    // Negative control only. Fork at the empty Wake, not the declaration.
    let name = "P.exhaustion";
    let native = capture(name);
    let marker = native.projection.interval.unwrap();
    let mut w = Simulator::timed(
        scenarios::header(name)?,
        Box::new(io::sink()),
        scenarios::timed_factory,
    )?;
    w.spawn_all()?;
    w.crash(NodeId(0))?;
    w.partition(NodeId(2), NodeId(0), 25)?;
    w.run(24)?;
    w.crash(NodeId(2))?;
    w.recover(NodeId(0))?;
    w.run(25)?;
    w.open_interval(&native.rows[marker - 1].get::<String>("case_sha256")?)?;
    w.run(34)?;
    assert_eq!(w.rows(), &native.rows[..w.rows().len()]);
    let client = json!({"type":"propose","value":"same"});
    w.run(35)?;
    w.client_message(NodeId(0), &client)?;
    if let Some(at) = next_life_at {
        w.run(40)?;
        w.crash(NodeId(0))?;
        w.run(41)?;
        w.recover(NodeId(0))?;
        w.run(at)?;
    } else {
        w.run(36)?;
    }
    w.client_message(NodeId(0), &client)?;
    w.run(60)?;
    assert!(w.recover(NodeId(2)).is_err());
    w.run(63)?;
    w.finalize("horizon")?;
    let t = Tape::read(&tape::encode(w.rows()))?;
    let replay = replay::timed(&t, Mode::Strict, scenarios::timed_factory)?;
    assert_eq!(replay.uncertified_answers, 0);
    Ok(t)
}

#[test]
fn off_script_clients_after_exhaustion_are_unallocated_not_faults() -> quorum::Result<()> {
    let t = exhaustion_clients(None)?;
    let account = timed_paxos_account::examine(&t)?;
    let f = &account["facts"];
    assert_eq!(f["fault"], json!(null));
    assert_eq!(f["proposals"], json!([]));
    let clients = f["clients"].as_array().unwrap();
    assert_eq!(clients.len(), 2);
    assert_eq!(f["exhausted_queues"], f["clients"]);
    assert_ne!(clients[0]["client"]["input"], clients[1]["client"]["input"]);
    for (o, at) in clients.iter().zip([35, 36]) {
        let s = &o["client"];
        assert_eq!(o["value"], "same");
        assert_eq!((s["node"].as_u64(), s["life"].as_u64()), (Some(0), Some(1)));
        assert_eq!(s["when"], at);
        let close = &t.rows[s["line"].as_u64().unwrap() as usize];
        assert_eq!(close.what, "close");
        assert_eq!(close.fields["count"], 0);
    }
    let r = progress::examine(&t)?;
    assert_eq!(r["trace"]["duties"], true);
    assert_eq!(r["open_work"]["status"], "pending");
    assert_eq!(r["open_work"]["pending"], f["clients"]);
    assert_eq!(r["verdict"], "setup_not_reached");
    assert_eq!(r["supplement"]["verified"], false);
    Ok(())
}

#[test]
fn exhaustion_in_a_new_life_neither_inherits_nor_hides_the_old_client() -> quorum::Result<()> {
    // Either side of the replacement's Wake at 50.
    for at in [45, 55] {
        let t = exhaustion_clients(Some(at))?;
        let account = timed_paxos_account::examine(&t)?;
        let f = &account["facts"];
        assert_eq!(f["fault"], json!(null));
        let clients = f["clients"].as_array().unwrap();
        assert_eq!(clients.len(), 2);
        assert_eq!(clients[0]["client"]["life"], 1);
        assert_eq!(clients[1]["client"]["life"], 2);
        assert_eq!(f["exhausted_queues"], json!([clients[1]]));
        let r = progress::examine(&t)?;
        let work = &r["open_work"];
        assert_eq!(work["status"], "not_established");
        assert_eq!(work["pending"], json!([clients[1]]));
        assert_eq!(work["outside_exhausted_queues"], json!([clients[0]]));
        assert_eq!(r["supplement"]["verified"], false);
    }
    Ok(())
}

#[test]
fn the_maximum_can_exhaust_a_role_without_missing_a_time_bound() {
    let t = capture("P.exhaustion");
    let replay = replay::timed(&t, Mode::Strict, scenarios::timed_factory).unwrap();
    assert_eq!(replay.uncertified_answers, 0);
    let r = progress::examine(&t).unwrap();
    assert_eq!(r["verdict"], "supplement_verified");
    assert_eq!(r["scope"], "supplement");
    assert_eq!(r["interval"]["host_through"], 63);
    assert_eq!(r["premises"]["status"], "established");
    assert_eq!(r["premises"]["deliveries"], json!([]));
    let a = &r["acquisition"];
    assert_eq!(a["inferred_role"], "exhausted");
    assert_eq!(a["due"], 34);
    assert_eq!(a["watermark"], json!([u64::MAX, 2]));
    assert_eq!(a["effects"], json!([]));
    assert!(a.get("by").is_none());
    assert_eq!(r["knowledge"]["conclusion"], "not_requested");
    assert_eq!(r["open_work"]["status"], "none");
    let campaign = &r["trace"]["campaign"];
    assert_eq!(campaign["epoch"]["ready"]["when"], 22);
    assert_eq!(
        campaign["voter_one_saves"],
        json!([campaign["epoch"]["quorum"][0]["backing"]["line"]])
    );
    assert_eq!(campaign["promise"]["send"]["life"], 1);
    assert_eq!(campaign["acceptor_response"], true);
    let recovery = &r["trace"]["reconstruction"];
    assert_eq!(recovery["own_maximum"], true);
    assert_eq!(recovery["result"]["save_count"], 2);
    assert_eq!(recovery["failed"], true);
    assert_eq!(recovery["starts"].as_array().unwrap().len(), 1);
    for cut in [&a["empty_close"], &recovery["attempt"]] {
        let prefix = Tape::read(&tape::encode(&t.rows[..cut.as_u64().unwrap() as usize])).unwrap();
        assert_eq!(
            progress::examine(&prefix).unwrap()["verdict"],
            "not_established"
        );
    }
}
