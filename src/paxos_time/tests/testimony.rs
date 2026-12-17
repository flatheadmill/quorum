//! Boundary discriminators adapted from the first independent source challenge.
//! These are literal inputs, not capture histories.
use super::*;

fn propose(value: &str) -> Event {
    Event::Client(json!({"type":"propose","value":value}))
}
fn accepts_at_zero(out: &[Desire]) -> Vec<(u64, String)> {
    out.iter()
        .filter_map(|d| match d {
            Desire::Send { to, message } if to.0 == 0 && message["type"] == "accept" => Some((
                message["slot"].as_u64().unwrap(),
                message["value"].as_str().unwrap().to_string(),
            )),
            _ => None,
        })
        .collect()
}

#[test]
fn an_old_nack_while_idle_raises_the_watermark_and_nothing_else() {
    let old = ballot(1, 0);
    let mut p = Boundary::new(cfg(), &[saved(old)]);
    assert_eq!(p.turn(37, Event::Start), (vec![], arm(46)));
    // No timer, no grace: the registration stays where Start put it.
    p.quiet(40, nack(old, ballot(4, 2)));
    // Only the Nack can explain a reservation above (4,2).
    let (out, _) = p.turn(46, Event::Wake);
    assert_eq!(
        out[0],
        Desire::Save {
            record: saved(ballot(5, 0))
        }
    );
}

#[test]
fn queued_occurrences_are_allocated_in_arrival_order() {
    let mut p = Boundary::new(cfg(), &[]);
    let a = ballot(1, 0);
    assert_eq!(p.turn(0, Event::Start).1, arm(9));
    p.quiet(2, propose("first"));
    p.quiet(3, propose("second"));
    p.quiet(4, propose("third"));
    p.turn(9, Event::Wake);
    p.quiet(10, vote(1, a, 0, vec![]));
    let (out, _) = p.turn(11, vote(2, a, 0, vec![]));
    assert_eq!(
        accepts_at_zero(&out),
        [(0, "first"), (1, "second"), (2, "third")].map(|(s, v)| (s, v.to_string()))
    );
}

#[test]
fn ready_testimony_precedes_adopted_and_fresh_accepts() {
    let a = ballot(1, 0);
    let mut p = Boundary::new(cfg(), &[saved(a)]);
    let b = ballot(2, 0);
    p.start(0, b);
    p.quiet(10, propose("fresh"));
    let report = Report {
        slot: Slot(4),
        ballot: a,
        value: json!("adopted"),
    };
    p.quiet(10, vote(1, b, 0, vec![report]));
    let (out, s) = p.turn(11, vote(2, b, 0, vec![]));
    assert_eq!(s, arm(15));
    let order = sends(&out);
    let expected: Vec<(i32, String, Option<u64>)> = [
        (1, "heartbeat", None),
        (2, "heartbeat", None),
        (0, "accept", Some(4)),
        (1, "accept", Some(4)),
        (2, "accept", Some(4)),
        (0, "accept", Some(5)),
        (1, "accept", Some(5)),
        (2, "accept", Some(5)),
    ]
    .map(|(to, kind, slot)| (to, kind.to_string(), slot))
    .to_vec();
    assert_eq!(order, expected);
}

#[test]
fn a_predecessors_own_prepare_is_not_evidence_for_its_successor() {
    let a = ballot(1, 0);
    let mut p = Boundary::new(cfg(), &[saved(a)]);
    assert_eq!(p.turn(12, Event::Start), (vec![], arm(21)));
    let (out, s) = p.turn(
        13,
        msg(
            0,
            Prepare {
                ballot: a,
                from_slot: Slot(0),
            },
        ),
    );
    // The local acceptor still promises. The proposer gets no anchor from itself.
    assert_eq!(s, None);
    assert!(
        matches!(&out[..],[Desire::Save{..},Desire::Send{message,..}] if message["type"]=="promise")
    );
}

#[test]
fn replies_for_a_superseded_ballot_give_no_weight_to_the_next() {
    let a = ballot(1, 0);
    let mut p = Boundary::new(cfg(), &[]);
    p.start(0, a);
    p.quiet(10, vote(1, a, 0, vec![]));
    assert_eq!(p.turn(11, vote(2, a, 0, vec![])).1, arm(15));
    let (out, _) = p.turn(12, client());
    assert_eq!(slots(&out), [0]);
    // Lose (1,0) to a matching Nack, then campaign again in the same life.
    assert_eq!(p.turn(13, nack(a, ballot(1, 2))).1, arm(22));
    let b = ballot(2, 0);
    let (out, s) = p.turn(22, Event::Wake);
    assert_eq!(out[0], Desire::Save { record: saved(b) });
    assert_eq!(s, arm(30));
    // Late Promises for the old ballot from two distinct acceptors.
    p.quiet(23, vote(1, a, 0, vec![]));
    p.quiet(23, vote(2, a, 0, vec![]));
    let report = Report {
        slot: Slot(0),
        ballot: a,
        value: json!("same"),
    };
    p.quiet(24, vote(1, b, 0, vec![report]));
    let (out, s) = p.turn(25, vote(2, b, 0, vec![]));
    assert_eq!(s, arm(29));
    assert_eq!(slots(&out), [0]);
    // Late Accepteds for the old ballot at the readopted slot and value.
    p.quiet(26, ack(1, a, 0));
    p.quiet(26, ack(2, a, 0));
    p.quiet(27, ack(1, b, 0));
    let (out, _) = p.turn(28, ack(2, b, 0));
    // The first ballot never reached its own quorum, so this is the first Commit.
    assert!(matches!(out[0], Desire::Commit { .. }));
    assert_eq!(
        sends(&out),
        [0, 1, 2].map(|n| (n, "chosen".to_string(), Some(0)))
    );
}

#[test]
fn a_promise_after_ready_cannot_reopen_adoption() {
    // In P.heal the late reports either are empty or name the slot
    // already proposed. Give the last voter an unseen slot instead.
    let old = ballot(2, 0);
    let active = ballot(3, 0);
    for late in [old, active] {
        let c = cases::cell("P.heal").unwrap().config();
        let mut p = Boundary::new(c, &[saved(old)]);
        assert_eq!(p.turn(0, Event::Start).1, arm(9));
        let (out, _) = p.turn(9, Event::Wake);
        assert_eq!(
            out[0],
            Desire::Save {
                record: saved(active)
            }
        );
        p.quiet(11, vote(3, active, 0, vec![]));
        assert_eq!(p.turn(11, vote(4, active, 0, vec![])).1, arm(15));
        let unseen = Report {
            slot: Slot(0),
            ballot: ballot(1, 1),
            value: json!("hidden"),
        };
        p.quiet(12, vote(5, late, 0, vec![unseen]));
        // Silence is not enough: the cursor and value must be intact.
        let (out, _) = p.turn(13, propose("fresh"));
        assert_eq!(
            sends(&out),
            [3, 4, 5].map(|n| (n, "accept".into(), Some(0)))
        );
        assert!(out.iter().all(|d| matches!(d, Desire::Send { message, .. }
            if message["ballot"] == json!(active) && message["value"] == "fresh")));
    }
}

#[test]
fn chosen_counts_only_from_its_owner_and_only_at_a_learner() {
    let b = ballot(1, 2);
    let chosen = |from| {
        msg(
            from,
            Chosen {
                ballot: b,
                slot: Slot(0),
                value: json!("same"),
            },
        )
    };
    let mut p = Boundary::new(cfg(), &[]);
    assert_eq!(p.turn(0, Event::Start).1, arm(9));
    p.quiet(1, chosen(1));
    let (out, s) = p.turn(2, chosen(2));
    assert_eq!(s, None);
    assert!(matches!(&out[..], [Desire::Commit { .. }]));
    let mut c = cfg();
    c.learners = vec![NodeId(1), NodeId(2)];
    let mut p = Boundary::new(c, &[]);
    assert_eq!(p.turn(0, Event::Start).1, arm(9));
    p.quiet(2, chosen(2));
}
