//! Judge discrimination, not additional protocol histories. Start from the
//! ledger of an actual capture. Vary one item of *public evidence* at the
//! judge boundary, leaving everything else (even continuous service) intact.
//! These counterfactuals deliberately bypass the account's answer checks.
use super::*;
use crate::{Incarnation, paxos_time::wire::Message, scenarios, tape};
use std::io;

struct Sample {
    rows: Vec<tape::Event>,
    marker: usize,
    opening: Projection,
    cell: &'static Cell,
    case: Case,
}
impl Sample {
    fn capture(name: &str) -> Self {
        let cell = cases::cell(name).unwrap();
        let sim = scenarios::capture(name, Box::new(io::sink())).unwrap();
        let marker = sim.check_projection().unwrap().interval.unwrap();
        let rows = sim.rows().to_vec();
        let opening = Projection::from_rows(&rows[..marker - 1]).unwrap();
        let mut case = contract(cell);
        if cell.dead() {
            split::anchor(&mut case, &rows[..marker - 1])
                .unwrap()
                .unwrap();
        }
        Self {
            rows,
            marker,
            opening,
            cell,
            case,
        }
    }
    fn window(&self) -> Window<'_> {
        Window {
            case: &self.case,
            rows: &self.rows,
            marker: self.marker,
            opening: self.opening.clone(),
            complete: true,
            next_advance: None,
        }
    }
    fn evidence(&self) -> Facts {
        let f = account::read(self.window().outcome(), &self.cell.config());
        assert_eq!(f.fault, None);
        f
    }
    fn setup(&self, f: &Facts) -> Value {
        setup::inspect(&self.window(), self.cell, f)
    }
    fn earns(&self, f: &Facts) -> bool {
        authority(&self.window(), self.cell, f).1.is_some()
    }
    fn trace(&self, f: &Facts) -> Value {
        trace(&self.window(), self.cell, f, f.epochs.last())
    }
}
const SPARSE: &str = "P.sparse.0000";
const HIDDEN: &str = "P.hidden-one.0000";

#[test]
fn each_loss_independently_revokes_an_otherwise_continuous_epoch() {
    let s = Sample::capture(SPARSE);
    let mut f = s.evidence();
    assert!(s.earns(&f));
    let at = f.knowledge[0].at;
    f.epochs[1].preemption = Some(at);
    assert!(!s.earns(&f));
    f.epochs[1].preemption = None;
    f.epochs[1].blocking = Some(f.proposals.last().unwrap().supports[..2].to_vec());
    assert!(!s.earns(&f));
    f.epochs[1].blocking = None;
    f.epochs[1].death = Some(at.line);
    assert!(!s.earns(&f));
}

#[test]
fn the_first_interior_and_last_send_each_matter_even_to_the_dead() {
    let s = Sample::capture(SPARSE);
    let mut f = s.evidence();
    let beats = f.epochs[1].beats.clone();
    // Only change testimony addressed to excluded proposer 0. Missing
    // first send, internal gap 8, and end gap 6 respectively.
    for t in [62, 66, 170] {
        f.epochs[1].beats = beats.clone();
        f.epochs[1]
            .beats
            .retain(|(peer, at)| peer.0 != 0 || at.when != t);
        assert!(!s.earns(&f), "removing heartbeat at {t}");
    }
    f.epochs[1].beats = beats;
    f.epochs[1].beats[2].1.when += 1;
    assert!(s.earns(&f)); // gap 5 allowed
}

#[test]
fn earned_epoch_requires_fresh_life_reservation_time_and_checked_prefix() {
    let mut s = Sample::capture(SPARSE);
    let mut f = s.evidence();
    let (a, _) = authority(&s.window(), s.cell, &f);
    assert_eq!(a["candidates"].as_array().unwrap().len(), 1);
    let saved = f.epochs[1].reservation;
    f.epochs[1].reservation.line = s.marker as u64 - 1;
    assert!(!s.earns(&f));
    f.epochs[1].reservation = saved;
    f.fault = Some(json!({"line":saved.line,"reason":"unchecked answer"}));
    assert!(!s.earns(&f));
    f.fault = None;
    s.opening.clocks.get_mut(&NodeId(1)).unwrap().incarnation = Incarnation(1);
    assert!(!s.earns(&f));
    s.opening.clocks.get_mut(&NodeId(1)).unwrap().incarnation = Incarnation(0);
    s.case.acquire_by = 61;
    assert!(!s.earns(&f));
    assert_eq!(s.trace(&f)["status"], "missed");
}

#[test]
fn equal_json_does_not_justify_a_different_origin_slot_life_or_time() {
    let s = Sample::capture(cases::QUEUE);
    let judge = |f: &Facts| work(&s.window(), s.cell, f);
    let mut f = s.evidence();
    let old = f.knowledge[0].origin.client;
    let other = f.knowledge[1].origin.client;
    assert_ne!(old, other);
    assert_eq!(f.knowledge[0].origin.value, f.knowledge[1].origin.value);
    f.knowledge[0].origin.client = other;
    assert_eq!(judge(&f).1["status"], "pending");
    f.knowledge[0].origin.client = old;
    f.knowledge[0].slot = Slot(4);
    assert_eq!(judge(&f).1["status"], "pending");
    f.knowledge[0].slot = Slot(3);
    let original = f.knowledge[0].at;
    f.knowledge[0].at.life = Incarnation(1);
    assert_eq!(judge(&f).1["status"], "pending");
    f.knowledge[0].at = original;
    f.knowledge[0].at.line = s.marker as u64 - 1;
    assert_eq!(judge(&f).1["status"], "pending");
    f.knowledge[0].at = original;
    f.knowledge[0].at.when = 81;
    let (k, open) = judge(&f);
    assert_eq!(k["observation"], "missed");
    assert_eq!(open["status"], "none"); // late but no longer open
}

#[test]
fn inheritance_needs_pre_marker_admission_adoption_and_resolution() {
    let s = Sample::capture(SPARSE);
    let pending = |f: &Facts| work(&s.window(), s.cell, f).1["status"] == "pending";
    let mut f = s.evidence();
    let p = f.proposals.last_mut().unwrap();
    let committed = p.learned.take();
    assert!(pending(&f));
    f.proposals.last_mut().unwrap().learned = committed;
    let prior = f.proposals.last_mut().unwrap().adopted_from.take();
    assert!(pending(&f));
    f.proposals.last_mut().unwrap().adopted_from = prior;
    assert!(!pending(&f));
    // Move all references together, so no equality check detects the move.
    f.clients[3].client.line = s.marker as u64 + 1;
    for p in f.proposals.iter_mut().filter(|p| p.slot == Slot(3)) {
        p.origin = f.clients[3].clone();
    }
    for k in &mut f.knowledge {
        k.origin = f.clients[3].clone();
    }
    assert!(pending(&f));
}

#[test]
fn trace_distinguishes_named_owner_charged_launch_retry_and_empty_gaps() {
    let h = Sample::capture(HIDDEN);
    let mut f = h.evidence();
    assert_eq!(h.trace(&f)["status"], "met");
    let lost = f.preemptions[0];
    let p = f
        .packets
        .values_mut()
        .find(|p| p.delivered == Some(lost))
        .unwrap();
    p.backing = None;
    assert_eq!(h.trace(&f)["status"], "missed");
    let s = Sample::capture(SPARSE);
    let mut f = s.evidence();
    let wrong = trace(&s.window(), s.cell, &f, f.epochs.first());
    assert_eq!(wrong["status"], "missed");
    f.reservations.push(*f.reservations.last().unwrap());
    assert_eq!(s.trace(&f)["status"], "missed");
    f.reservations.pop();
    f.retries.push(f.epochs[1].ready);
    assert_eq!(s.trace(&f)["status"], "missed");
    f.retries.clear();
    f.proposals[0].supports.push(f.promises[0].1);
    assert_eq!(s.trace(&f)["status"], "missed");
}

#[test]
fn transfer_requires_actual_survivor_support_no_early_learning_and_drops() {
    let s = Sample::capture(SPARSE);
    let mut f = s.evidence();
    let proof = f.proposals[3].supports.pop().unwrap();
    let report = s.setup(&f);
    assert_eq!(report["old_work"]["chosen_by_t0"], true); // two still certify
    assert_eq!(report["status"], "setup_not_reached"); // but one named support missing
    f.proposals[3].supports.push(proof);
    let when = f.knowledge[0].at.when;
    f.knowledge[0].at.when = s.cell.t0;
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
    f.knowledge[0].at.when = when;
    f.packets
        .values_mut()
        .find(|p| matches!(p.message, Message::Accept { slot: Slot(0), .. }))
        .unwrap()
        .dropped = None;
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
}

#[test]
fn contact_old_service_and_script_are_separate_setup_checks() {
    let mut s = Sample::capture(SPARSE);
    let mut f = s.evidence();
    f.epochs[0].beats.clear();
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
    let mut f = s.evidence();
    f.packets.retain(|_, p| {
        !(p.to == NodeId(2)
            && matches!(
                p.message,
                Message::Heartbeat {
                    ballot: Ballot(_, NodeId(0))
                }
            ))
    });
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
    let f = s.evidence();
    let r = s.rows.iter_mut().find(|r| r.what == "external").unwrap();
    r.fields.get_mut("message").unwrap()["value"] = json!("wrong");
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
}

#[test]
fn a_fulfilled_send_is_not_a_reservation_at_the_hidden_cut() {
    let mut s = Sample::capture(HIDDEN);
    let mut f = s.evidence();
    let old = f.promises.remove(0);
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
    f.promises.insert(0, old);
    // Isolate the cut-shape reader. In particular, Send has no record key.
    let send = s
        .rows
        .iter()
        .find(|r| r.what == "result" && r.why == "send")
        .unwrap()
        .clone();
    let r = s
        .rows
        .iter_mut()
        .find(|r| r.what == "result" && r.why == "save")
        .unwrap();
    let at = line(r);
    let parent = r.fields["parent_input_id"].clone();
    r.why = send.why;
    r.fields = send.fields;
    r.fields.insert("parent_input_id".into(), parent);
    let report = s.setup(&f);
    assert_eq!(report["status"], "setup_not_reached");
    assert_eq!(report["faults"][0]["cut"]["results"], json!([at]));
}

#[test]
fn a_split_quorum_is_not_a_majority_of_all_configured_processes() {
    let mut s = Sample::capture(SPARSE);
    // 2 of 3 voters, 3 of 6 processes. Other host debts are orthogonal.
    s.case.live = vec![NodeId(1), NodeId(3), NodeId(4)];
    let failures = |x: &Sample| {
        assess(x.window(), x.cell, json!({})).unwrap()["premises"]["failures"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["kind"] == "no_majority")
    };
    assert!(!failures(&s));
    s.case.live.pop();
    assert!(failures(&s));
}

#[test]
fn observed_outcomes_cannot_substitute_for_clear_work_or_a_clean_trace() {
    let met = json!({"conclusion":"satisfied"});
    let none = json!({"status":"none"});
    let clean = json!({"status":"met"});
    assert!(obligations_met(&met, &met, &none, &clean));
    assert!(!obligations_met(
        &met,
        &met,
        &json!({"status":"pending"}),
        &clean
    ));
    assert!(!obligations_met(
        &met,
        &met,
        &none,
        &json!({"status":"missed"})
    ));
}

#[test]
fn campaign_cut_anchor_excludes_the_next_epoch_and_demands_both_contacts() {
    let s = Sample::capture("P.dead-campaigner.0002");
    let f = s.evidence();
    let mut declared = contract(s.cell);
    let prefix = &s.rows[..s.marker - 1];
    let cut = split::anchor(&mut declared, prefix).unwrap().unwrap();
    let t = cut["when"].as_u64().unwrap();
    assert_eq!(
        (declared.s, declared.acquire_by, declared.horizon),
        (t, t + 41, t + 131)
    );
    assert!(
        split::anchor(
            &mut contract(s.cell),
            &prefix[..cut["line"].as_u64().unwrap() as usize - 1]
        )
        .unwrap()
        .is_none()
    );
    assert_eq!(s.setup(&f)["status"], "established");
    let mut f = f;
    // Remove only the original owner's contact to the campaigner. It is
    // not live after the cut but it was owed this earlier contact.
    f.packets.retain(|_, p| {
        !(p.to == NodeId(1)
            && matches!(
                p.message,
                Message::Heartbeat {
                    ballot: Ballot(_, NodeId(0))
                }
            ))
    });
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
}
#[test]
fn visible_debt_requires_the_announcement_and_the_exact_exposed_voters() {
    for (n, count) in [(0, 0), (1, 1), (2, 3)] {
        let name = format!("P.dead-campaigner.{n:04}");
        let s = Sample::capture(&name);
        let mut f = s.evidence();
        let report = s.setup(&f);
        assert_eq!(
            report["campaign"]["promises_by_drain"]
                .as_array()
                .unwrap()
                .len(),
            count
        );
        let p = f
            .packets
            .values_mut()
            .find(|p| {
                p.to == NodeId(2)
                    && p.message
                        == Message::Announce {
                            ballot: Ballot(1, NodeId(1)),
                        }
            })
            .unwrap();
        p.delivered.as_mut().unwrap().when = s.case.s + 4;
        assert_eq!(s.setup(&f)["status"], "setup_not_reached");
        if count > 0 {
            let mut f = s.evidence();
            let i = f
                .promises
                .iter()
                .position(|(b, _)| *b == Ballot(1, NodeId(1)))
                .unwrap();
            f.promises.remove(i);
            assert_eq!(s.setup(&f)["status"], "setup_not_reached");
        }
    }
}
#[test]
fn two_hidden_promises_cannot_be_pooled_at_one_voter_or_spent_twice() {
    let s = Sample::capture("P.hidden-two.0000");
    let mut f = s.evidence();
    let preempt = &f.preemptions[0];
    assert!(split::charged(&s.window(), s.cell, &f, &[preempt]));
    assert!(!split::charged(
        &s.window(),
        s.cell,
        &f,
        &[preempt, preempt]
    ));
    f.promises[0].1.node = NodeId(5);
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
    assert_eq!(s.trace(&f)["status"], "missed");
}
#[test]
fn arrival_order_needs_same_acceptor_ancestry_and_no_second_anchor() {
    let mut s = Sample::capture("P.nack-first.0000");
    let mut f = s.evidence();
    assert_eq!(s.trace(&f)["status"], "met");
    let n = f.preemptions[0];
    let nack = f
        .packets
        .values_mut()
        .find(|p| p.delivered == Some(n))
        .unwrap();
    nack.responding_to = None;
    assert_eq!(s.trace(&f)["status"], "missed");
    let f = s.evidence();
    let mut extra = s
        .rows
        .iter()
        .find(|r| {
            r.when == 22 && r.what == "result" && r.why == "schedule" && r.fields["node"] == 1
        })
        .unwrap()
        .clone();
    extra.when = 23;
    let i = s.rows.partition_point(|r| r.when <= 23);
    s.rows.insert(i, extra);
    assert_eq!(s.trace(&f)["status"], "missed");
}

#[test]
fn a_staggered_race_needs_one_fresh_sustained_epoch_not_first_or_last_ready() {
    let s = Sample::capture("P.churn.0072");
    let mut f = s.evidence();
    assert!(s.earns(&f));
    // A duplicated candidate cannot be resolved by picking the first.
    f.epochs.push(s.evidence().epochs.pop().unwrap());
    assert!(!s.earns(&f));
    f.epochs.pop();
    // A higher reservation rules out the old epoch, but earns nothing
    // of its own without distinct durable support and service.
    let e = f.epochs.last().unwrap();
    f.reservations.push((Ballot(2, NodeId(1)), e.reservation));
    assert!(!s.earns(&f));
    f.reservations.pop();
    let e = f.epochs.last_mut().unwrap();
    e.quorum[0] = e.quorum[1].clone();
    assert!(!s.earns(&f));
    let mut f = s.evidence();
    f.promises.clear();
    assert!(!s.earns(&f));
}

// The paired no-step-down adversary at the judge seam. Grant the
// losing process a Ready site and testimony, not a winning certificate.
#[test]
fn blocking_a_lower_ballot_does_not_retire_a_second_owner() {
    let s = Sample::capture("P.churn.0072");
    let mut f = s.evidence();
    let mut other = s.evidence().epochs.pop().unwrap();
    let lower = NodeId(1);
    (other.ballot, other.reservation) = *f
        .reservations
        .iter()
        .find(|(_, s)| s.node == lower)
        .unwrap();
    other.ready.node = lower;
    other.quorum.clear();
    other.blocking = Some(
        f.promises
            .iter()
            .filter(|(b, _)| *b > other.ballot)
            .map(|(_, s)| *s)
            .collect(),
    );
    for (peer, send) in &mut other.beats {
        if *peer == lower {
            *peer = NodeId(2);
        }
        send.node = lower;
    }
    let end = other.beats[2].1;
    f.epochs.push(other);
    let (r, winner) = authority(&s.window(), s.cell, &f);
    assert!(winner.is_none());
    assert_eq!(r["open_ready"].as_array().unwrap().len(), 2);
    assert_eq!(r["candidates"][1]["eligible"], false);
    for peer in r["candidates"][1]["service"].as_array().unwrap() {
        assert_eq!(peer["ok"], true);
    }
    // An asserted step-down followed by fresh sends is no better.
    f.epochs[1].preemption = Some(end);
    assert!(!s.earns(&f));
    f.epochs[1].beats.truncate(2);
    for i in [1, 0] {
        let (r, winner) = authority(&s.window(), s.cell, &f);
        assert!(std::ptr::eq(winner.unwrap(), &f.epochs[1 - i]));
        assert_eq!(r["open_ready"], json!([winner.unwrap().ready]));
        assert_eq!(r["candidates"][i]["eligible"], false);
        f.epochs.reverse();
    }
}

#[test]
fn a_completing_vote_alone_is_not_the_whole_quorum() {
    let s = Sample::capture("P.churn.0072");
    let mut f = s.evidence();
    let e = f.epochs.last_mut().unwrap();
    e.quorum.retain(|v| v.dispatch == e.ready);
    assert_eq!(e.quorum.len(), 1);
    assert!(!s.earns(&f));
}

#[test]
fn no_ballot_jump_or_retransmission_in_the_healthy_race() {
    let s = Sample::capture("P.churn.0072");
    let mut f = s.evidence();
    let launch = f
        .reservations
        .iter_mut()
        .find(|(_, s)| s.node == NodeId(1))
        .unwrap();
    launch.0 = Ballot(2, NodeId(1));
    assert_eq!(s.trace(&f)["status"], "missed");
    let mut f = s.evidence();
    f.retries.push(f.epochs[0].reservation);
    assert_eq!(s.trace(&f)["status"], "missed");
}

#[test]
fn the_opening_arm_and_its_supersession_need_independent_witnesses() {
    let mut s = Sample::capture("P.churn.0080");
    let mut f = s.evidence();
    assert_eq!(s.trace(&f)["status"], "met");
    let first = s.trace(&f)["contenders"][0]["deliveries"][0]["dispatch"]
        .as_u64()
        .unwrap();
    let p = f
        .packets
        .values_mut()
        .find(|p| p.delivered.is_some_and(|d| d.line == first))
        .unwrap();
    p.backing = None;
    assert_eq!(s.trace(&f)["status"], "missed");
    let f = s.evidence();
    s.opening.clocks.get_mut(&NodeId(1)).unwrap().registration = None;
    assert_eq!(s.trace(&f)["status"], "missed");
    let mut s = Sample::capture("P.churn.0008");
    let mut f = s.evidence();
    // One honest launch plus a supposed reservation by the contender
    // whose arm was replaced, not a duplicate by the launcher.
    let site = f
        .promises
        .iter()
        .find(|(_, p)| p.node == NodeId(1))
        .unwrap()
        .1;
    f.reservations.push((Ballot(1, NodeId(1)), site));
    assert_eq!(s.trace(&f)["contenders"][0]["action"], "unwitnessed");
    assert_eq!(s.trace(&f)["status"], "missed");
    let mut f = s.evidence();
    f.reservations.push(f.reservations[0]);
    assert_eq!(s.trace(&f)["status"], "missed");
    // Even if its arm had already changed, move the pause: wrong setup.
    let f = s.evidence();
    s.rows.iter_mut().find(|r| r.what == "pause").unwrap().when += 1;
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
}

// Isolate the diagnostic guards without making a different inhabitant
// or asking projection to certify an impossible turn.
fn diagnostic(s: &Sample, f: &Facts, premises: &str, setup: &str) -> Value {
    let w = s.window();
    let (mut a, winner) = authority(&w, s.cell, f);
    a["conclusion"] = json!(conclusion(
        premises,
        setup,
        a["observation"].as_str().unwrap(),
        false,
        false
    ));
    let mut r = json!({"premises":{"status":premises},"setup":{"status":setup},
        "acquisition":a,"trace":trace(&w,s.cell,f,winner),"verdict":"not_established"});
    immediate::diagnose(&w, f, &mut r);
    r
}

#[test]
fn a_miss_requires_the_script_and_host_even_when_both_timers_match() {
    let s = Sample::capture("P.immediate.0072");
    let f = s.evidence();
    let read = |premises, setup| diagnostic(&s, &f, premises, setup);
    assert_eq!(
        read("established", "established")["diagnostic"]["result"],
        "miss"
    );
    for r in [
        read("failed", "established"),
        read("established", "setup_not_reached"),
    ] {
        assert_eq!(r["trace"]["observed"], true);
        assert_eq!(r["diagnostic"]["result"], "not_established");
    }
}

#[test]
fn a_later_account_fault_invalidates_a_matching_first_change() {
    let s = Sample::capture("P.immediate.0072");
    let mut f = s.evidence();
    f.fault = Some(json!({"line":f.preemptions.last().unwrap().line,"reason":"unchecked answer"}));
    let r = diagnostic(&s, &f, "established", "established");
    assert_eq!(r["trace"]["first_timer_change"]["matched"], true);
    assert_eq!(r["trace"]["observed"], false);
    assert_eq!(r["diagnostic"]["result"], "not_established");
}

#[test]
fn the_changed_arm_and_the_contact_that_cancels_a_wake_both_matter() {
    for id in ["P.immediate.0072", "P.immediate.0008"] {
        let mut s = Sample::capture(id);
        let f = s.evidence();
        let t = s.trace(&f);
        let displaced = t["first_timer_change"]["kind"] == "preempted";
        let arm = if displaced {
            &t["first_timer_change"]["schedule"]
        } else {
            &t["contenders"][0]["deliveries"][2]["schedule"]
        };
        let fields = &mut s.rows[arm.as_u64().unwrap() as usize - 1].fields;
        let due = fields["deadline"].as_u64().unwrap();
        fields.insert("deadline".into(), json!(due + 1));
        let r = diagnostic(&s, &f, "established", "established");
        assert_eq!(r["trace"]["first_timer_change"]["matched"], !displaced);
        assert_eq!(r["trace"]["contenders"][0]["matched"], displaced);
        assert_eq!(r["diagnostic"]["result"], "not_established");
    }
}

#[test]
fn missing_end_coverage_is_an_acquisition_miss_without_a_second_launch() {
    let s = Sample::capture("P.immediate.0008");
    let mut f = s.evidence();
    let before = diagnostic(&s, &f, "established", "established");
    assert_eq!(before["diagnostic"]["result"], "hit");
    f.epochs[0].beats.retain(|(_, send)| send.when <= 140);
    let r = diagnostic(&s, &f, "established", "established");
    let d = &r["diagnostic"];
    assert_eq!(d["result"], "miss");
    assert_eq!(r["trace"]["launch_budget"], true);
    assert_eq!(
        d["first_failed_obligation"]["kind"],
        "sustained_acquisition"
    );
    assert_eq!(
        d["first_failed_obligation"]["line"],
        d["acquisition_failure_line"]
    );
    assert_eq!(
        d["acquisition_failure_line"],
        r["acquisition"]["horizon_boundary"]
    );
    assert!(r["acquisition"]["sustained"].is_null());
}

const LOW: &str = "P.return.0000";
const HIGH: &str = "P.return.0001";

#[test]
fn a_continuing_epoch_needs_the_actual_earlier_launch_and_both_durable_votes() {
    let s = Sample::capture(LOW);
    let w = s.window();
    let mut f = s.evidence();
    let (new, winner) = authority(&w, s.cell, &f);
    assert!(winner.is_none());
    assert_eq!(new["candidates"], json!([]));
    assert_eq!(returning::continuity(&w, s.cell, &f)["observation"], "met");
    for i in 0..2 {
        let mut changed = s.evidence();
        let missing = changed.epochs[0].quorum[i].backing;
        changed.promises.retain(|&(_, at)| at != missing);
        assert_eq!(s.setup(&changed)["status"], "setup_not_reached");
        assert_eq!(
            returning::continuity(&w, s.cell, &changed)["observation"],
            "missed"
        );
    }
    let first = f.epochs[0].quorum[0].clone();
    f.epochs[0].quorum[1] = first;
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
    let mut f = s.evidence();
    let r = f.epochs[0].reservation;
    f.reservations.retain(|&(_, at)| at != r);
    assert_eq!(
        returning::continuity(&w, s.cell, &f)["observation"],
        "missed"
    );
}

#[test]
fn a_checked_return_contact_cannot_replace_continued_service_or_vice_versa() {
    let s = Sample::capture(LOW);
    let w = s.window();
    let mut f = s.evidence();
    for p in f.packets.values_mut() {
        if p.to == NodeId(0) && p.delivered.is_some_and(|d| d.when <= 47) {
            p.backing = None;
        }
    }
    let x = returning::continuity(&w, s.cell, &f);
    assert_eq!(x["sustained"], true);
    assert_eq!(x["timely"], false);
    assert_eq!(x["observation"], "missed");
    for node in [NodeId(0), NodeId(2)] {
        let mut f = s.evidence();
        f.epochs[0]
            .beats
            .retain(|&(n, b)| n != node || b.when <= 152);
        let x = returning::continuity(&w, s.cell, &f);
        assert_eq!(x["timely"], true);
        assert_eq!(x["observation"], "missed");
        assert_eq!(s.setup(&f)["status"], "established");
    }
}

#[test]
fn an_extra_launch_or_retry_is_not_clean_continuity() {
    let s = Sample::capture(LOW);
    let mut f = s.evidence();
    assert_eq!(s.trace(&f)["status"], "met");
    let dispatch = f.epochs[0].beats.last().unwrap().1;
    f.retries.push(dispatch);
    assert_eq!(s.trace(&f)["status"], "missed");
    f.retries.clear();
    f.reservations.push((Ballot(2, NodeId(1)), dispatch));
    assert_eq!(s.trace(&f)["launch_budget"], false);
}

#[test]
fn a_takeover_needs_a_new_quorum_and_the_old_owners_local_retirement() {
    let s = Sample::capture(HIGH);
    let mut f = s.evidence();
    assert!(s.earns(&f));
    assert_eq!(s.trace(&f)["status"], "met");
    f.epochs[0].preemption = None;
    assert_eq!(s.trace(&f)["status"], "missed");
    assert_eq!(s.setup(&f)["status"], "established");
    let mut f = s.evidence();
    let old = f.epochs[0].quorum[0].clone();
    f.epochs[1].quorum[0] = old;
    assert!(!s.earns(&f));
    let mut f = s.evidence();
    f.epochs[1].reservation = f.reservations[1].1;
    assert!(!s.earns(&f));
    let mut f = s.evidence();
    f.epochs[1].quorum.pop();
    assert!(!s.earns(&f));
}

#[test]
fn the_renewed_arm_is_the_frozen_patience_not_merely_some_arm() {
    // The contact is real and timely. Only the deadline it produced differs.
    let mut s = Sample::capture(LOW);
    let f = s.evidence();
    let before = returning::continuity(&s.window(), s.cell, &f);
    assert_eq!(before["observation"], "met");
    let i = before["contact"]["registration"].as_u64().unwrap() as usize - 1;
    let due = s.rows[i].fields["deadline"].as_u64().unwrap();
    s.rows[i].fields["deadline"] = json!(due - 4);
    let after = returning::continuity(&s.window(), s.cell, &f);
    assert_eq!(after["sustained"], true);
    assert!(after["contact"].is_null());
    assert_eq!(after["observation"], "missed");
}

#[test]
fn an_owner_that_went_quiet_before_the_marker_is_not_an_incumbent() {
    // The takeover history has no continuity check to fall back on.
    let s = Sample::capture(HIGH);
    let mut f = s.evidence();
    assert_eq!(s.setup(&f)["status"], "established");
    f.epochs[0].beats.retain(|(_, at)| at.when <= 30);
    assert_eq!(s.setup(&f)["incumbent"]["checked"], false);
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
}

#[test]
fn the_restored_watermark_is_part_of_the_opening() {
    // Same records on disk, but the returned life started below them.
    let s = Sample::capture(HIGH);
    let mut f = s.evidence();
    let start = f
        .publications
        .iter_mut()
        .find(|p| {
            p["cause"] == "start" && p["dispatch"]["node"] == 0 && p["dispatch"]["when"] == 40
        })
        .unwrap();
    assert_eq!(start["watermark"], json!(Ballot(2, NodeId(0))));
    start["watermark"] = json!(Ballot(1, NodeId(0)));
    assert_eq!(s.setup(&f)["returning"]["checked"], false);
    assert_eq!(s.setup(&f)["status"], "setup_not_reached");
}

#[test]
fn the_new_campaign_is_the_least_ballot_above_the_restored_watermark() {
    let s = Sample::capture(HIGH);
    let mut f = s.evidence();
    assert_eq!(s.trace(&f)["status"], "met");
    let higher = Ballot(4, NodeId(0));
    f.reservations.last_mut().unwrap().0 = higher;
    f.epochs[1].ballot = higher;
    let t = s.trace(&f);
    assert_eq!(t["launch_budget"], false);
    assert_eq!(t["status"], "missed");
}

#[test]
fn a_takeover_from_an_owner_that_fell_silent_at_the_marker_is_not_the_cost_of_w() {
    // Service through 40 is intact, so the opening still holds. From the
    // marker on the old owner sends nothing. 0 then campaigns because it
    // heard nobody, which any watermark would do.
    let s = Sample::capture(HIGH);
    let mut f = s.evidence();
    f.epochs[0].beats.retain(|(_, at)| at.when < 40);
    assert_eq!(s.setup(&f)["status"], "established");
    assert!(s.earns(&f));
    assert_eq!(
        s.trace(&f)["status"],
        "missed",
        "no lower heartbeat was refused and the old owner had stopped serving"
    );
}

#[test]
fn a_lower_heartbeat_and_service_to_both_peers_are_independent() {
    // At delay three, a pre-marker Send still reaches the returned life.
    let s = Sample::capture("P.return.0003");
    let mut f = s.evidence();
    f.epochs[0].beats.retain(|(_, send)| send.when < 40);
    let trace = s.trace(&f);
    assert_eq!(s.setup(&f)["status"], "established");
    assert_eq!(trace["displacement"]["refused"], true);
    assert_eq!(trace["displacement"]["served"], false);
    assert_eq!(trace["status"], "missed");

    let mut f = s.evidence();
    for p in f.packets.values_mut() {
        if p.to == NodeId(0)
            && p.send.node == NodeId(1)
            && matches!(p.message, Message::Heartbeat { .. })
        {
            p.delivered = None;
        }
    }
    let trace = s.trace(&f);
    assert_eq!(trace["displacement"]["served"], true);
    assert_eq!(trace["displacement"]["refused"], false);
    assert_eq!(trace["status"], "missed");
}

#[test]
fn the_start_registration_is_not_inferred_from_the_winning_time() {
    for name in [LOW, HIGH] {
        let mut s = Sample::capture(name);
        let f = s.evidence();
        assert_eq!(s.trace(&f)["return_arm"], 49);
        s.opening.clocks.get_mut(&NodeId(0)).unwrap().registration =
            Some(crate::time::LocalTime(45));
        assert_eq!(s.trace(&f)["status"], "missed");
    }
}

#[test]
fn a_bad_opening_or_account_cannot_verify_a_return() {
    let s = Sample::capture(HIGH);
    let w = s.window();
    let mut f = s.evidence();
    let valid = assess(s.window(), s.cell, json!({})).unwrap();
    assert_eq!(valid["supplement"]["verified"], true);
    let mut r = valid.clone();
    r["setup"]["status"] = json!("setup_not_reached");
    returning::check(&w, s.cell, &f, &mut r);
    assert_eq!(r["supplement"]["verified"], false);
    let mut r = valid;
    f.fault = Some(json!({"line":w.marker+1}));
    returning::check(&w, s.cell, &f, &mut r);
    assert_eq!(r["supplement"]["verified"], false);
}
