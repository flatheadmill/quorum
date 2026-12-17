//! Row and ledger edits below are reader discriminators, not additional captures.
use super::*;
use crate::scenarios;
use std::io;

fn fixture(id: &str, test: impl FnOnce(&Window, Facts, Facts)) {
    let c = cases::cell(id).unwrap();
    let sim = scenarios::capture(id, Box::new(io::sink())).unwrap();
    let marker = sim.check_projection().unwrap().interval.unwrap();
    let rows = sim.rows();
    let case = contract(c);
    let w = Window {
        rows,
        marker,
        case: &case,
        opening: Projection::from_rows(&rows[..marker - 1]).unwrap(),
        complete: true,
        next_advance: None,
    };
    let prefix = account::read(&rows[..marker], &c.config());
    let f = account::read(w.outcome(), &c.config());
    assert!(prefix.fault.is_none() && f.fault.is_none());
    test(&w, prefix, f)
}

#[test]
fn the_same_nack_bytes_do_not_identify_the_refused_request() {
    fixture("P.heal", |w, mut f, _| {
        let release = release::inspect(w, &f).unwrap();
        assert_eq!(release["checked"], true);
        let nack = &release["voter_5"][2];
        let id = MessageId(nack["id"].as_u64().unwrap());
        let earlier = f
            .packets
            .values()
            .find(|p| p.message == f.packets[&id].message && p.send.node == NodeId(3))
            .unwrap();
        let other_request = earlier.responding_to;
        f.packets.get_mut(&id).unwrap().responding_to = other_request;
        let r = release::inspect(w, &f).unwrap();
        assert!(r["voter_5"][2]["proof"].is_null());
        assert_eq!(r["checked"], false);
    })
}

#[test]
fn the_latest_disk_cannot_back_the_old_refusal() {
    fixture("P.heal", |w, mut f, _| {
        let release = release::inspect(w, &f).unwrap();
        let id = MessageId(release["voter_5"][2]["id"].as_u64().unwrap());
        let latest = f
            .promises
            .iter()
            .find(|(b, s)| *b == NEW && s.node == NodeId(5))
            .unwrap()
            .1;
        f.packets.get_mut(&id).unwrap().backing = Some(latest);
        assert_eq!(release::inspect(w, &f).unwrap()["checked"], false);
    })
}

#[test]
fn a_stale_accepted_would_move_the_quorum_one_dispatch_not_one_tick() {
    fixture("P.heal", |w, mut prefix, mut f| {
        assert!(learned(&f, NEW));
        let stale = proposal(&prefix, OLD).unwrap().votes[&NodeId(3)].clone();
        prefix
            .proposals
            .iter_mut()
            .find(|p| p.ballot == NEW)
            .unwrap()
            .votes
            .insert(NodeId(3), stale);
        assert_eq!(
            release::inspect(w, &prefix).unwrap()["no_weight_at_open"],
            false
        );
        let p = f.proposals.iter_mut().find(|p| p.ballot == NEW).unwrap();
        let earlier = p.votes[&NodeId(3)].dispatch;
        assert_eq!(earlier.when, p.learned.unwrap().when);
        p.learned = Some(earlier);
        assert!(!learned(&f, NEW));
    })
}

#[test]
fn the_older_equal_value_is_not_the_new_owners_adoption_source() {
    fixture("P.heal", |_, _, mut f| {
        assert!(adopted(&f, OTHER, NEW));
        let earlier = proposal(&f, OLD).unwrap().supports[0];
        f.proposals
            .iter_mut()
            .find(|p| p.ballot == NEW)
            .unwrap()
            .adopted_from = Some(earlier);
        assert!(!adopted(&f, OTHER, NEW));
    })
}

#[test]
fn ready_cannot_move_to_the_first_or_a_held_promise() {
    fixture("P.heal", |w, mut f, _| {
        let i = f.epochs.iter().position(|e| e.ballot == NEW).unwrap();
        let first = f.epochs[i].quorum[0].dispatch;
        let actual = f.epochs[i].ready;
        assert_eq!(first.when, actual.when);
        f.epochs[i].ready = first;
        assert_eq!(release::inspect(w, &f).unwrap()["ready_from_pair"], false);
        f.epochs[i].ready = actual;
        let delayed = f
            .packets
            .values()
            .find(|p| {
                p.send.node == NodeId(5)
                    && matches!(p.message, Message::Promise { ballot: OLD, .. })
            })
            .unwrap();
        f.epochs[i].quorum[0].dispatch = delayed.delivered.unwrap();
        assert_eq!(release::inspect(w, &f).unwrap()["ready_from_pair"], false);
    })
}

#[test]
fn a_previous_commit_does_not_replace_the_new_accept_batch() {
    for (name, old, new) in [("P.heal", OTHER, NEW), ("P.heal.learner", OLD, OTHER)] {
        fixture(name, |_, _, mut f| {
            assert!(adopted(&f, old, new));
            let p = f.proposals.iter_mut().find(|p| p.ballot == new).unwrap();
            p.sends.pop();
            assert!(!adopted(&f, old, new));
        });
    }
}

#[test]
fn the_retained_commit_is_not_a_second_learning_at_the_new_quorum() {
    fixture("P.heal.learner", |w, _, mut f| {
        let p = proposal(&f, OTHER).unwrap();
        f.knowledge.push(account::Knowledge {
            at: p.learned.unwrap(),
            ballot: OTHER,
            slot: p.slot,
            origin: p.origin.clone(),
        });
        assert_eq!(catch_up(w, &f).0["observation"], "missed");
    })
}

#[test]
fn knowledge_belongs_to_a_live_learner_and_the_original_occurrence() {
    fixture("P.heal.learner", |w, _, mut f| {
        assert_eq!(catch_up(w, &f).0["observation"], "met");
        f.knowledge[2].at.life = Incarnation(0);
        assert_eq!(catch_up(w, &f).1["missing"], json!([2]));
        f.knowledge[2].at.life = Incarnation(1);
        f.knowledge[1].origin.client.line += 1;
        assert_eq!(catch_up(w, &f).1["missing"], json!([1]));
    })
}

#[test]
fn every_new_certificate_requires_its_own_chosen() {
    fixture("P.heal", |_, _, mut f| {
        let send = chosen(&f, NEW, 2).unwrap().send;
        f.packets.retain(|_, q| q.send != send);
        assert!(broadcast(&f, OLD));
        assert!(learned(&f, NEW));
        assert!(!broadcast(&f, NEW));
    });
}

#[test]
fn extra_batches_do_not_hide_behind_the_right_certificate() {
    for name in ["P.heal", "P.heal.learner"] {
        fixture(name, |w, _, f| {
            assert!(batch_error(w.rows, &f).is_none());
            let p = f.proposals.last().unwrap();
            for turn in [p.issued, p.learned.unwrap()] {
                let batch: Vec<_> = w
                    .rows
                    .iter()
                    .filter(|r| {
                        fulfilled(r, "send")
                            && r.fields["parent_input_id"] == turn.input.0
                            && matches!(
                                r.fields["message"]["type"].as_str(),
                                Some("accept" | "chosen")
                            )
                    })
                    .cloned()
                    .collect();
                assert_eq!(batch.len(), 3);
                let mut rows = w.rows.to_vec();
                let i = line(&batch[2]) as usize;
                rows.splice(i..i, batch);
                assert!(batch_error(&rows, &f).is_some());
                rows = w.rows.to_vec();
                rows[i - 1].fields["parent_input_id"] = json!(turn.input.0 + 1);
                assert!(batch_error(&rows, &f).is_some());
            }
        });
    }
}

fn learner(edit: impl FnOnce(&Window, &mut Facts), missing: Value, observation: &str) {
    fixture("P.heal.learner", |w, _, mut f| {
        let (k, open) = catch_up(w, &f);
        assert_eq!(
            (&k["observation"], &open["missing"]),
            (&json!("met"), &json!([]))
        );
        edit(w, &mut f);
        let (k, open) = catch_up(w, &f);
        assert_eq!(open["missing"], missing);
        assert_eq!(k["observation"], observation);
    })
}

// Rule: 1 is credited with the Commit it kept from before the marker, 2
// with a Commit after it. The edits preserve receipt before Commit.
#[test]
fn which_side_of_the_marker_a_commit_lies_on_is_part_of_the_claim() {
    // 2 "learned" before the old owner died: early learning, not catch-up.
    learner(
        |w, f| {
            let at = f.knowledge[2].at;
            let early = w.marker as u64 - 2;
            let chosen = f
                .packets
                .values_mut()
                .find(|p| {
                    p.delivered
                        .is_some_and(|d| d.input == at.input && d.node == at.node)
                })
                .unwrap();
            chosen.delivered.as_mut().unwrap().line = early;
            f.knowledge[2].at.line = early + 1;
        },
        json!([2]),
        "missed",
    );
    // 1's only Commit dated after the marker: not the retained one.
    learner(
        |w, f| f.knowledge[1].at.line = w.marker as u64 + 1,
        json!([1]),
        "missed",
    );
}

// Rule: 2 learns under the successor's ballot; the dead owner's Chosen
// never reached it.
#[test]
fn the_new_life_learns_under_the_successors_ballot() {
    learner(|_, f| f.knowledge[2].ballot = OLD, json!([2]), "missed");
}

// Rule: the Commit belongs to the turn that received that Chosen.
#[test]
fn a_commit_in_another_turn_is_not_caused_by_the_new_chosen() {
    learner(|_, f| f.knowledge[2].at.input.0 += 1, json!([2]), "missed");
}

// Rule: both learners by 79. Only the tick is moved.
#[test]
fn knowledge_one_tick_after_the_bound_is_late() {
    learner(|_, f| f.knowledge[2].at.when = 80, json!([]), "missed");
}

// Rule: the fresh certificate is exactly the votes of 3 and 4. A ledger
// that also lists the old Accepted of 5, without moving the completing
// dispatch, still describes a counted stale vote.
#[test]
fn a_stale_vote_listed_beside_the_two_fresh_ones_is_still_weight() {
    fixture("P.heal", |_, _, mut f| {
        assert!(learned(&f, NEW));
        let stale = f
            .packets
            .values()
            .find(|p| {
                p.send.node == NodeId(5)
                    && matches!(&p.message, Message::Accepted { ballot, .. } if *ballot == OLD)
            })
            .unwrap()
            .clone();
        let mut vote = proposal(&f, NEW).unwrap().votes[&NodeId(4)].clone();
        vote.reply_send = stale.send;
        vote.backing = stale.backing.unwrap();
        vote.dispatch = stale.delivered.unwrap();
        let p = f.proposals.iter_mut().find(|p| p.ballot == NEW).unwrap();
        let learned_at = p.learned;
        p.votes.insert(NodeId(5), vote);
        assert_eq!(p.learned, learned_at);
        assert!(!learned(&f, NEW));
    })
}

// Rule: each old request of 5 rests on the reservation of the ballot it
// names. Re-attributing it to the (2,0) reservation is not its ancestry.
#[test]
fn an_old_request_reattributed_to_the_new_reservation_has_no_ancestry() {
    fixture("P.heal", |w, f, _| {
        let release = release::inspect(w, &f).unwrap();
        assert_eq!(release["checked"], true);
        let new = epoch(&f, NEW).unwrap().reservation;
        for i in 0..3 {
            let mut f = account::read(
                &w.rows[..w.marker],
                &cases::cell("P.heal").unwrap().config(),
            );
            let id = MessageId(
                release["voter_5"][i]["proof"]["request_id"]
                    .as_u64()
                    .unwrap(),
            );
            f.packets.get_mut(&id).unwrap().backing = Some(new);
            let r = release::inspect(w, &f).unwrap();
            assert!(r["voter_5"][i]["proof"].is_null(), "reply {i}");
            assert_eq!(r["checked"], false);
        }
    })
}

#[test]
fn every_duty_at_each_held_reply_is_pinned_even_with_the_same_wake() {
    fixture("P.heal", |w, mut f, _| {
        let r = release::inspect(w, &f).unwrap();
        for reply in r["voter_5"].as_array().unwrap() {
            let i = f
                .publications
                .iter()
                .position(|p| p["dispatch"]["line"] == reply["dispatch"])
                .unwrap();
            for (field, wrong) in [
                ("watermark", json!(OTHER)),
                ("grace", json!(NEW)),
                ("acquire", json!(44)),
                ("p1", json!(40)),
                ("p2", json!(43)),
                ("heartbeat", json!(39)),
                ("surviving", json!(39)),
                ("expected", json!({"deadline":38})),
            ] {
                let right = f.publications[i][field].clone();
                f.publications[i][field] = wrong;
                let r = release::inspect(w, &f).unwrap();
                assert_eq!(r["checked"], false, "{field} at {}", reply["dispatch"]);
                f.publications[i][field] = right;
            }
        }
        assert_eq!(release::inspect(w, &f).unwrap()["checked"], true);
    })
}
