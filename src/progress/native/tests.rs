//! Counterfactual opening fixtures deliberately have no matrix credit.
use super::*;
use crate::{Simulator, scenarios, tape};
use std::io;

fn capture(name: &str) -> Tape {
    let w = cases::capture(name, Box::new(io::sink())).unwrap();
    Tape::read(&tape::encode(w.rows())).unwrap()
}
fn report(name: &str) -> Value {
    super::super::examine(&capture(name)).unwrap()
}

#[test]
fn idle_is_not_any_late_suffix() {
    let a = report("R.omit-heartbeat.0000");
    let b = report("R.idle.0000");
    assert_eq!(a["premises"]["status"], "established");
    assert_eq!(a["verdict"], "service_violated");
    let epochs = a["acquisition"]["candidates"].as_array().unwrap();
    assert_eq!(epochs.len(), 19);
    assert_eq!(epochs[0]["service"][0]["misses"][0]["due"], 29);
    assert_eq!(epochs[18]["sustained"], true);
    assert_eq!(epochs[18]["epoch"]["quorum"]["at"], 596);
    assert!(a["acquisition"].get("by").is_none());
    assert_eq!(a["acquisition"]["first_quorum"]["at"], 20);
    assert_eq!(b["verdict"], "stable_idle");
    assert_eq!(b["open_work"]["status"], "none");
}

#[test]
fn diagnostics_and_supplements_do_not_earn_bounded_success() {
    for n in ["R.entries", "R.grants"] {
        let r = report(n);
        assert_eq!(r["scope"], "supplement");
        assert_eq!(r["premises"]["status"], "failed");
        assert_eq!(r["acquisition"]["conclusion"], "no_conclusion");
        assert_eq!(r["verdict"], "supplement_verified");
    }
    for n in ["R.one-way.0000", "R.isolated.0000"] {
        let r = report(n);
        assert_eq!(r["verdict"], "failed_link");
        assert_eq!(r["knowledge"]["conclusion"], "no_conclusion");
    }
}

#[test]
fn high_term_and_noop_omission_are_separate_obligations() {
    let high = report("R.high-term.0000");
    assert_eq!(high["setup"]["anchors"]["k"], 1);
    assert_eq!(high["setup"]["anchors"]["m"], 2);
    assert_eq!(high["trace"]["at"], 300);
    assert_eq!(high["knowledge"]["targets"][0]["command"]["when"], 309);
    assert_eq!(
        high["knowledge"]["targets"][1]["leadership_noop"]["when"],
        306
    );
    assert_eq!(high["verdict"], "satisfied");
    for n in ["R.noop-omitted-pair.0000", "R.noop-omitted-stale.0000"] {
        let r = report(n);
        assert_eq!(r["acquisition"]["conclusion"], "satisfied");
        assert_eq!(r["verdict"], "knowledge_violated");
        assert_eq!(r["open_work"]["unknown"].as_array().unwrap().len(), 2);
    }
}

#[test]
fn no_early_success_or_case_substitution() {
    let t = capture("R.pair.0000");
    let mut rows = t.rows;
    rows.pop();
    let partial = Tape::read(&tape::encode(&rows)).unwrap();
    assert_eq!(
        super::super::examine(&partial).unwrap()["verdict"],
        "not_established"
    );
    let mut h = partial.projection.header.clone().unwrap();
    h.nodes[0].config["members"] = json!([0, 2, 1]);
    assert!(cases::construct(&h.nodes[0], &[]).is_err());
    assert!(examine(&partial, &h).is_err());
    h.nodes[0].config["members"] = json!([0, 1, 2]);
    h.nodes[0].config["case"] = json!("R.stale.0000");
    assert!(examine(&partial, &h).is_err());
}

fn adversary(name: &str, s: u64, drain: u64, crash: u64) -> (Simulator, Cell) {
    // Only this fixture's check of opening facts gets a synthetic cell.
    // Production examine() admits only the sealed literal and its digest.
    let mut c: Cell = serde_json::from_value(json!(cases::cell(name).unwrap())).unwrap();
    c.s = s;
    c.drain = drain;
    c.t0 = s + drain;
    c.script["crash"] = json!(crash);
    let mut w = Simulator::timed(
        cases::header(name).unwrap(),
        Box::new(io::sink()),
        scenarios::timed_factory,
    )
    .unwrap();
    w.spawn_all().unwrap();
    (w, c)
}
fn reject(mut sim: Simulator, c: Cell) -> (Value, Value) {
    sim.run(c.s).unwrap();
    sim.open_interval(&c.digest()).unwrap();
    sim.run(c.horizon + c.tail).unwrap();
    sim.finalize("horizon").unwrap();
    let t = Tape::read(&tape::encode(sim.rows())).unwrap();
    assert!(super::super::examine(&t).is_err());
    let marker = t.projection.interval.unwrap();
    let case = contract(&c, &t);
    let w = Window {
        case: &case,
        marker,
        rows: &t.rows,
        opening: Projection::from_rows(&t.rows[..marker - 1]).unwrap(),
        complete: true,
        next_advance: None,
    };
    let f = read::read(&w, &c);
    assert!(f.faults.is_empty(), "{:?}", f.faults);
    let setup = setup::inspect(&t, &w, &c, &f).unwrap();
    assert_eq!(setup["status"], "setup_not_reached");
    (setup, host::measure(&w).unwrap())
}
fn cut(w: &mut Simulator, c: u64) {
    w.run(c).unwrap();
    w.arm_crash(NodeId(0), w.next_input_id(), 3).unwrap();
    w.client_message(NodeId(0), "x").unwrap();
}
#[test]
fn hostile_openings_an_edge_hold_and_a_second_drain() {
    let (mut w, c) = adversary("R.pair.0000", 40, 3, 40);
    w.run(34).unwrap();
    w.partition(NodeId(0), NodeId(1), 12).unwrap();
    w.partition(NodeId(1), NodeId(2), 10).unwrap();
    cut(&mut w, 40);
    let (_, h) = reject(w, c);
    let faults = h["failures"].as_array().unwrap();
    assert!(faults.iter().any(|x| x["kind"] == "directed_link"));
    assert!(faults.iter().any(|x| x["kind"] == "opening_drain"
        && x["evidence"]["by"] == 43
        && x["evidence"]["received_at"] == 46));
}
#[test]
fn hostile_openings_a_recovered_survivor_and_delayed_contact() {
    let (mut w, c) = adversary("R.pair.0000", 88, 3, 60);
    w.run(53).unwrap();
    w.partition(NodeId(0), NodeId(2), 38).unwrap();
    cut(&mut w, 60);
    w.run(61).unwrap();
    w.crash(NodeId(1)).unwrap();
    w.run(62).unwrap();
    w.recover(NodeId(1)).unwrap();
    let (s, h) = reject(w, c);
    assert_eq!(h["status"], "established");
    assert_eq!(s["anchors"]["contacts"]["2"][0], 91);
    assert!(
        s["failures"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x["reason"] == "missing credible contact")
    );
}
#[test]
fn hostile_openings_an_outstanding_grant_even_if_drained() {
    let (w, c) = adversary("R.stale.0000", 17, 3, 17);
    let (s, _) = reject(w, c);
    assert!(
        s["failures"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x["reason"] == "cross-window grant")
    );
}

#[test]
fn missing_all_start_arms_is_an_outcome_violation_not_a_late_host() {
    // Reader falsification only, deliberately not a canonical strict run.
    struct Silent;
    impl crate::time::Node for Silent {
        fn receive(
            &mut self,
            _: &mut crate::Context,
            _: &crate::time::Input,
        ) -> Option<crate::time::Schedule> {
            None
        }
    }
    let c = cases::cell("R.idle.0000").unwrap();
    let mut w = Simulator::timed(
        cases::header(&c.id).unwrap(),
        Box::new(io::sink()),
        |_, _| Ok(Box::new(Silent)),
    )
    .unwrap();
    w.spawn_all().unwrap();
    w.open_interval(&c.digest()).unwrap();
    w.run(c.horizon + c.tail).unwrap();
    w.finalize("horizon").unwrap();
    let t = Tape::read(&tape::encode(w.rows())).unwrap();
    assert!(
        crate::replay::timed(&t, crate::replay::Mode::Strict, scenarios::timed_factory).is_err()
    );
    let r = super::super::examine(&t).unwrap();
    assert_eq!(r["premises"]["status"], "established");
    assert_eq!(r["acquisition"]["conclusion"], "violated");
    assert_eq!(r["open_work"]["status"], "none");
}
