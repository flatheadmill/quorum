//! Role boundaries the capture cannot exercise after its final Wake.
use super::*;
use crate::scenarios;
use std::io;

fn roles() -> Config {
    let c = cases::cell("P.exhaustion").unwrap().config();
    assert_eq!(c.initial_round, u64::MAX);
    assert_eq!(c.proposers, [NodeId(0), NodeId(2)]);
    assert_eq!(c.acceptors, [NodeId(0), NodeId(1), NodeId(2)]);
    assert_eq!(c.learners, c.acceptors);
    c
}

fn promise(b: Ballot) -> Value {
    json!(Record::Promised {
        ballot: b,
        from_slot: Slot(0)
    })
}

#[test]
fn an_own_maximum_reservation_is_not_a_remote_maximum_promise() {
    let high = ballot(u64::MAX, 2);
    let low = ballot(u64::MAX, 0);
    for b in [low, high] {
        assert!(Paxos::restore(b.1, roles(), &[saved(b)]).is_err());
        assert!(Paxos::restore(b.1, roles(), &[saved(b), promise(b)]).is_err());
    }
    // A greater owner already occupies the last round. Construction,
    // Start, and a serviced opportunity still precede exhaustion.
    let mut p = Boundary::new(roles(), &[promise(high)]);
    assert_eq!(p.turn(0, Event::Start), (vec![], arm(9)));
    p.quiet(9, Event::Wake);
}

#[test]
fn exhaustion_is_not_an_idle_timer_waiting_for_contact() {
    let low = ballot(u64::MAX, 0);
    let high = ballot(u64::MAX, 2);
    let mut p = Boundary::new(roles(), &[]);
    assert_eq!(p.turn(0, Event::Start), (vec![], arm(9)));
    assert_eq!(
        p.turn(5, msg(2, Announce { ballot: high })),
        (vec![], arm(14))
    );
    p.quiet(14, Event::Wake);
    p.quiet(15, msg(2, Heartbeat { ballot: high }));
    p.quiet(16, msg(2, Announce { ballot: high }));
    p.quiet(17, nack(low, high));
    assert_eq!(
        p.turn(
            18,
            msg(
                2,
                Prepare {
                    ballot: high,
                    from_slot: Slot(0)
                }
            )
        ),
        (
            vec![
                Desire::Save {
                    record: promise(high)
                },
                Desire::Send {
                    to: NodeId(2),
                    message: json!(Promise {
                        ballot: high,
                        from_slot: Slot(0),
                        accepted: vec![]
                    })
                }
            ],
            None
        )
    );
}

#[test]
fn a_lower_maximum_owner_still_leaves_one_legal_ballot() {
    let high = ballot(u64::MAX, 2);
    let low = ballot(u64::MAX, 0);
    let mut expected = vec![
        Desire::Save {
            record: saved(high),
        },
        Desire::Send {
            to: NodeId(0),
            message: json!(Announce { ballot: high }),
        },
    ];
    expected.extend((0..3).map(|n| Desire::Send {
        to: NodeId(n),
        message: json!(Prepare {
            ballot: high,
            from_slot: Slot(0)
        }),
    }));
    // The same watermark delivered by dispatch or reconstructed from disk.
    for from_disk in [true, false] {
        let prefix = if from_disk {
            vec![promise(low)]
        } else {
            vec![]
        };
        let id = NodeId(2);
        let mut p = Paxos::restore(id, roles(), &prefix).unwrap();
        let mut turn = |t, event| {
            let mut out = vec![];
            let schedule = p.receive(
                &mut Context::new(id, &mut out),
                &Input {
                    to: id,
                    input_id: InputId(t),
                    observed_at: LocalTime(t),
                    event,
                },
            );
            (out, schedule)
        };
        assert_eq!(turn(0, Event::Start), (vec![], arm(20)));
        let due = if from_disk {
            20
        } else {
            assert_eq!(turn(5, msg(0, Announce { ballot: low })), (vec![], arm(25)));
            25
        };
        assert_eq!(turn(due, Event::Wake), (expected.clone(), arm(due + 8)));
    }
}

fn after_exhaustion_wake() -> Boundary {
    let w = scenarios::capture("P.exhaustion", Box::new(io::sink())).unwrap();
    let mut p = Boundary::new(roles(), &[]);
    let top = ballot(u64::MAX, 2);
    // Replay the recorded inputs of 0's actual recovered life. Nothing
    // is delivered to this process after the Wake in the history.
    let mut answers = vec![];
    for r in w
        .rows()
        .iter()
        .filter(|r| r.what == "dispatch" && r.fields["to"] == 0 && r.fields["incarnation"] == 1)
    {
        let input = r.timed_input().unwrap();
        p.1 = input.input_id.0;
        let mut out = vec![];
        let s = p.0.receive(&mut Context::new(input.to, &mut out), &input);
        answers.push((input.observed_at.0, out, s));
    }
    assert_eq!(
        answers,
        vec![
            (24, vec![], arm(33)),
            (25, vec![], arm(34)),
            (
                25,
                vec![
                    Desire::Save {
                        record: promise(top)
                    },
                    Desire::Send {
                        to: NodeId(2),
                        message: json!(Promise {
                            ballot: top,
                            from_slot: Slot(0),
                            accepted: vec![]
                        })
                    }
                ],
                None
            ),
            (25, vec![], None),
            (34, vec![], None)
        ]
    );

    p
}

#[test]
fn the_exhausted_life_can_still_accept_and_learn() {
    accept_and_learn(after_exhaustion_wake(), 35);
}

#[test]
fn a_client_after_exhaustion_neither_revives_nor_disables_the_node() {
    let mut p = after_exhaustion_wake();
    p.quiet(35, client());
    p.quiet(36, client());
    p.quiet(
        37,
        msg(
            2,
            Heartbeat {
                ballot: ballot(u64::MAX, 2),
            },
        ),
    );
    // No legal ballot can expose the queue. Other roles must still
    // give the same answers as in the continuation without clients.
    accept_and_learn(p, 38);
}

#[test]
#[should_panic(expected = "unsupported client role")]
fn a_proposer_before_start_cannot_take_a_client() {
    Boundary::new(roles(), &[]).turn(0, client());
}

#[test]
#[should_panic(expected = "unsupported client role")]
fn a_nonproposer_cannot_take_a_client() {
    let id = NodeId(1);
    let mut p = Paxos::restore(id, roles(), &[]).unwrap();
    let mut out = vec![];
    for (t, event) in [(0, Event::Start), (1, client())] {
        p.receive(
            &mut Context::new(id, &mut out),
            &Input {
                to: id,
                input_id: InputId(t),
                observed_at: LocalTime(t),
                event,
            },
        );
    }
}

fn accept_and_learn(mut p: Boundary, at: u64) {
    // Literal inputs only. A synthetic continuation is not a new tape.
    let top = ballot(u64::MAX, 2);
    let slot = Slot(0);
    let value = json!("v");
    let accept = msg(
        2,
        Accept {
            ballot: top,
            slot,
            value: value.clone(),
        },
    );
    let save = Desire::Save {
        record: json!(Record::Accepted {
            ballot: top,
            slot,
            value: value.clone()
        }),
    };
    let reply = Desire::Send {
        to: NodeId(2),
        message: json!(Accepted {
            ballot: top,
            slot,
            value: value.clone()
        }),
    };
    assert_eq!(
        p.turn(at, accept.clone()),
        (vec![save, reply.clone()], None)
    );
    assert_eq!(p.turn(at + 1, accept), (vec![reply], None));
    let chosen = msg(
        2,
        Chosen {
            ballot: top,
            slot,
            value: value.clone(),
        },
    );
    assert_eq!(
        p.turn(at + 2, chosen.clone()),
        (vec![Desire::Commit { slot, entry: value }], None)
    );
    p.quiet(at + 3, chosen);
}

// W = (MAX-1, 2) and I am 0: round MAX-1 is taken by a higher id, so the
// least legal ballot is (MAX, 0), the last one I will ever own. It must be
// reserved, not refused one round early. Then a higher owner at MAX
// preempts it and nothing is left.
#[test]
fn the_last_carry_into_the_maximum_round_is_legal_and_then_nothing_is() {
    let below = ballot(u64::MAX - 1, 2);
    let last = ballot(u64::MAX, 0);
    for from_disk in [true, false] {
        let history = if from_disk {
            vec![promise(below)]
        } else {
            vec![]
        };
        // The declared history starts too high to exercise the carry.
        let mut c = roles();
        c.initial_round = u64::MAX - 1;
        let mut p = Boundary::new(c, &history);
        assert_eq!(p.turn(0, Event::Start), (vec![], arm(9)));
        let due = if from_disk {
            9
        } else {
            assert_eq!(
                p.turn(3, msg(2, Announce { ballot: below })),
                (vec![], arm(12))
            );
            12
        };
        let (out, s) = p.turn(due, Event::Wake);
        assert_eq!(
            out.first(),
            Some(&Desire::Save {
                record: saved(last)
            })
        );
        assert_eq!(
            sends(&out),
            [
                (2, "announce".into(), None),
                (0, "prepare".into(), None),
                (1, "prepare".into(), None),
                (2, "prepare".into(), None)
            ]
        );
        assert!(
            out[1..]
                .iter()
                .all(|d| matches!(d,Desire::Send{message,..} if message["ballot"]==json!(last)))
        );
        assert_eq!(s, arm(due + 8));
        // (MAX,2) outranks it: preempted, one acquisition deadline, then exhausted.
        let top = ballot(u64::MAX, 2);
        assert_eq!(
            p.turn(due + 1, msg(2, Announce { ballot: top })),
            (vec![], arm(due + 10))
        );
        p.quiet(due + 10, Event::Wake);
        p.quiet(due + 11, msg(2, Heartbeat { ballot: top }));
    }
}
