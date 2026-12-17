//! Synthetic boundary inputs only. These are not protocol histories.
mod exhaustion;
mod testimony;
use super::{
    cases,
    policy::Paxos,
    wire::{Message::*, *},
};
use crate::{
    Context, Desire, InputId, NodeId, Slot,
    time::{Event, Input, LocalTime, Node, Schedule},
};
use serde_json::{Value, json};

fn cfg() -> Config {
    cases::cell("P.orphan.0000").unwrap().config()
}
fn ballot(r: u64, owner: i32) -> Ballot {
    Ballot(r, NodeId(owner))
}
fn arm(t: u64) -> Option<Schedule> {
    Some(Schedule {
        deadline: Some(LocalTime(t)),
    })
}
fn msg(from: i32, m: Message) -> Event {
    Event::Message {
        from: NodeId(from),
        payload: json!(m),
    }
}
fn client() -> Event {
    Event::Client(json!({"type":"propose","value":"same"}))
}
fn vote(from: i32, b: Ballot, f: u64, accepted: Vec<Report>) -> Event {
    msg(
        from,
        Promise {
            ballot: b,
            from_slot: Slot(f),
            accepted,
        },
    )
}
fn ack(from: i32, b: Ballot, s: u64) -> Event {
    msg(
        from,
        Accepted {
            ballot: b,
            slot: Slot(s),
            value: json!("same"),
        },
    )
}
fn nack(r: Ballot, b: Ballot) -> Event {
    msg(
        1,
        Nack {
            rejected_ballot: r,
            promised_ballot: b,
        },
    )
}
fn saved(b: Ballot) -> Value {
    json!(Record::CampaignReserved { ballot: b })
}
fn sends(out: &[Desire]) -> Vec<(i32, String, Option<u64>)> {
    out.iter()
        .filter_map(|d| {
            if let Desire::Send { to, message } = d {
                Some((
                    to.0,
                    message["type"].as_str().unwrap().into(),
                    message["slot"].as_u64(),
                ))
            } else {
                None
            }
        })
        .collect()
}
fn slots(out: &[Desire]) -> Vec<u64> {
    sends(out)
        .into_iter()
        .filter_map(|(p, _, s)| if p == 0 { s } else { None })
        .collect()
}

struct Boundary(Paxos, u64);
impl Boundary {
    fn new(c: Config, history: &[Value]) -> Self {
        Self(Paxos::restore(NodeId(0), c, history).unwrap(), 0)
    }
    fn turn(&mut self, t: u64, e: Event) -> (Vec<Desire>, Option<Schedule>) {
        self.1 += 1;
        let mut out = vec![];
        let s = self.0.receive(
            &mut Context::new(NodeId(0), &mut out),
            &Input {
                to: NodeId(0),
                input_id: InputId(self.1),
                observed_at: LocalTime(t),
                event: e,
            },
        );
        (out, s)
    }
    fn quiet(&mut self, t: u64, e: Event) {
        assert_eq!(self.turn(t, e), (vec![], None));
    }
    fn start(&mut self, t: u64, b: Ballot) {
        assert_eq!(self.turn(t, Event::Start), (vec![], arm(t + 9)));
        let (out, s) = self.turn(t + 9, Event::Wake);
        assert_eq!(s, arm(t + 17));
        assert_eq!(out[0], Desire::Save { record: saved(b) });
        assert_eq!(
            sends(&out),
            [
                (1, "announce"),
                (2, "announce"),
                (0, "prepare"),
                (1, "prepare"),
                (2, "prepare")
            ]
            .map(|(p, k)| (p, k.into(), None))
        );
    }
}

#[test]
fn immediate_idle_still_learns_and_checked_contact_still_buys_patience() {
    let c = cases::cell("P.immediate.0000").unwrap().config();
    let mut p = Boundary::new(c.clone(), &[]);
    assert_eq!(p.turn(0, Event::Start).1, arm(9));
    let b = ballot(1, 2);
    p.quiet(8, msg(2, Announce { ballot: b }));
    let (out, s) = p.turn(9, Event::Wake);
    assert_eq!(
        out[0],
        Desire::Save {
            record: saved(ballot(2, 0))
        }
    );
    assert_eq!(s, arm(17));
    let mut p = Boundary::new(c, &[]);
    p.turn(0, Event::Start);
    let (out, s) = p.turn(
        9,
        msg(
            2,
            Prepare {
                ballot: b,
                from_slot: Slot(0),
            },
        ),
    );
    assert_eq!(s, None);
    assert_eq!(sends(&out), [(2, "promise".into(), None)]);
    assert_eq!(
        p.turn(9, msg(2, Heartbeat { ballot: b })),
        (vec![], arm(18))
    );
}

#[test]
fn immediate_preemption_is_one_tick_even_when_the_watermark_is_not_new() {
    let c = cases::cell("P.immediate.0000").unwrap().config();
    let old = ballot(1, 0);
    let a = ballot(2, 0);
    let b = ballot(3, 2);
    for evidence in [
        msg(2, Announce { ballot: b }),
        nack(a, b),
        msg(2, Heartbeat { ballot: b }),
    ] {
        let mut p = Boundary::new(c.clone(), &[saved(old)]);
        p.start(0, a);
        p.quiet(10, nack(old, b));
        assert_eq!(p.turn(11, evidence), (vec![], arm(12)));
        p.quiet(11, msg(2, Announce { ballot: b }));
        assert_eq!(
            p.turn(12, msg(2, Heartbeat { ballot: b })),
            (vec![], arm(21))
        );
    }
}

#[test]
fn old_nack_poison_does_not_mask_preemption_or_spend_grace() {
    let (old, active, top) = (ballot(1, 0), ballot(2, 0), ballot(4, 2));
    for ready in [false, true] {
        for direct in [top, ballot(3, 2)] {
            let mut p = Boundary::new(cfg(), &[saved(old)]);
            p.start(37, active);
            if ready {
                p.quiet(47, vote(1, active, 0, vec![]));
                assert_eq!(p.turn(48, vote(2, active, 0, vec![])).1, arm(52));
                assert_eq!(p.turn(49, client()).1, None);
            }
            p.quiet(50, nack(old, top));
            assert_eq!(
                p.turn(51, msg(2, Announce { ballot: direct })),
                (vec![], arm(60))
            );
            assert_eq!(
                p.turn(52, msg(2, Announce { ballot: top })),
                (vec![], if direct == top { None } else { arm(61) })
            );
            assert_eq!(
                p.turn(53, msg(2, Heartbeat { ballot: top })),
                (vec![], arm(62))
            );
            p.quiet(
                54,
                msg(
                    2,
                    Heartbeat {
                        ballot: ballot(3, 2),
                    },
                ),
            );
            p.quiet(54, msg(1, Heartbeat { ballot: top }));
            p.quiet(
                54,
                msg(
                    0,
                    Heartbeat {
                        ballot: ballot(9, 0),
                    },
                ),
            );
            p.quiet(
                54,
                msg(
                    7,
                    Announce {
                        ballot: ballot(9, 7),
                    },
                ),
            );
            p.quiet(54, nack(ballot(1, 2), ballot(9, 2)));
            p.quiet(54, nack(old, old));
            p.quiet(54, vote(1, active, 0, vec![]));
            p.quiet(54, ack(1, active, 0));
            let (out, s) = p.turn(
                55,
                msg(
                    2,
                    Prepare {
                        ballot: top,
                        from_slot: Slot(0),
                    },
                ),
            );
            assert_eq!(s, None);
            assert!(
                matches!(&out[..],[Desire::Save{..},Desire::Send{message,..}] if message["type"]=="promise")
            );
            assert_eq!(p.turn(56, msg(2, Heartbeat { ballot: top })).1, arm(65));
            let (out, _) = p.turn(65, Event::Wake);
            assert_eq!(
                out[0],
                Desire::Save {
                    record: saved(ballot(5, 0))
                }
            );
        }
    }
}

#[test]
fn matching_nack_and_direct_first_each_give_one_anchor() {
    let (a, b) = (ballot(1, 0), ballot(1, 2));
    for direct_first in [true, false] {
        let mut p = Boundary::new(cfg(), &[]);
        p.start(0, a);
        let mut pair = [msg(2, Announce { ballot: b }), nack(a, b)];
        if !direct_first {
            pair.reverse();
        }
        let [first, last] = pair;
        assert_eq!(p.turn(10, first), (vec![], arm(19)));
        p.quiet(11, last);
        assert_eq!(p.turn(12, msg(2, Heartbeat { ballot: b })).1, arm(21));
    }
}

#[test]
fn equal_occurrences_are_not_requeued_or_confused_with_adoption() {
    for (through, fresh) in [(3, 5), (8, 9)] {
        let mut c = cfg();
        c.from_slot = Slot(3);
        let mut p = Boundary::new(c.clone(), &[]);
        let a = ballot(1, 0);
        assert_eq!(p.turn(0, Event::Start).1, arm(9));
        p.quiet(2, client());
        p.quiet(2, client());
        p.turn(9, Event::Wake);
        p.quiet(10, vote(1, a, 3, vec![]));
        assert_eq!(slots(&p.turn(11, vote(2, a, 3, vec![])).0), [3, 4]);
        assert_eq!(p.turn(12, nack(a, ballot(1, 2))).1, arm(21));
        p.quiet(13, client());
        p.quiet(13, client());
        for restart in [false, true] {
            let mut replacement = Boundary::new(c.clone(), &[saved(a)]);
            let x = if restart {
                replacement.turn(12, Event::Start);
                &mut replacement
            } else {
                &mut p
            };
            let b = ballot(2, 0);
            let (out, _) = x.turn(21, Event::Wake);
            assert_eq!(out[0], Desire::Save { record: saved(b) });
            let report = Report {
                slot: Slot(through),
                ballot: a,
                value: json!("same"),
            };
            x.quiet(22, vote(1, b, 3, vec![report]));
            let (out, s) = x.turn(23, vote(2, b, 3, vec![]));
            assert_eq!(s, arm(27));
            if restart {
                assert_eq!(slots(&out), [through]);
                assert_eq!(slots(&x.turn(24, client()).0), [through + 1]);
            } else {
                assert_eq!(slots(&out), [through, fresh, fresh + 1]);
            }
        }
    }
}

#[test]
fn invalid_report_and_duplicate_weight_cannot_freeze_adoption() {
    let a = ballot(1, 0);
    let mut p = Boundary::new(cfg(), &[saved(a)]);
    let b = ballot(2, 0);
    p.start(0, b);
    let r = Report {
        slot: Slot(7),
        ballot: a,
        value: Value::Null,
    };
    p.quiet(10, vote(1, b, 0, vec![r.clone()]));
    p.quiet(10, vote(1, b, 0, vec![]));
    p.quiet(10, vote(2, b, 0, vec![r.clone(), r.clone()]));
    p.quiet(
        10,
        vote(
            2,
            b,
            0,
            vec![Report {
                value: json!("wrong"),
                ..r.clone()
            }],
        ),
    );
    let (out, s) = p.turn(
        11,
        vote(
            2,
            b,
            0,
            vec![Report {
                ballot: ballot(1, 2),
                value: json!("higher"),
                ..r
            }],
        ),
    );
    assert_eq!(s, arm(15));
    assert_eq!(slots(&out), [7]);
    assert!(matches!(&out[2],Desire::Send{message,..} if message["value"]=="higher"));
    p.quiet(12, vote(0, b, 0, vec![]));
    assert!(serde_json::from_value::<Message>(json!({"type":"propose"})).is_err());
}

#[test]
fn publication_due_delivery_supersession_and_tied_retries() {
    let mut p = Boundary::new(cfg(), &[]);
    let a = ballot(1, 0);
    p.start(0, a);
    p.quiet(11, vote(1, a, 0, vec![]));
    p.quiet(17, client());
    let (out, s) = p.turn(18, Event::Wake);
    assert_eq!(s, arm(26));
    assert_eq!(sends(&out), [0, 2].map(|n| (n, "prepare".into(), None)));
    let (out, s) = p.turn(26, vote(2, a, 0, vec![]));
    assert_eq!(s, arm(30)); // supersedes the due P1
    assert_eq!(slots(&out), [0]);
    p.quiet(29, ack(0, a, 0));
    p.quiet(29, ack(0, a, 0));
    assert_eq!(p.turn(30, Event::Wake).1, arm(34));
    assert_eq!(p.turn(34, client()).1, None); // neither slide nor steal the due Wake
    let (out, s) = p.turn(34, Event::Wake);
    assert_eq!(s, arm(38));
    assert_eq!(
        sends(&out),
        vec![
            (1, "accept".into(), Some(0)),
            (2, "accept".into(), Some(0)),
            (0, "accept".into(), Some(1)),
            (1, "accept".into(), Some(1)),
            (2, "accept".into(), Some(1)),
            (1, "heartbeat".into(), None),
            (2, "heartbeat".into(), None)
        ]
    );
    p.quiet(35, ack(2, a, 1));
    for slot in [0, 1] {
        let (out, s) = p.turn(36, ack(1, a, slot));
        assert_eq!(s, None);
        assert!(matches!(out[0], Desire::Commit { .. }));
        assert_eq!(
            sends(&out),
            [0, 1, 2].map(|n| (n, "chosen".into(), Some(slot)))
        );
        p.quiet(36, ack(2, a, slot));
    }
    assert_eq!(p.turn(52, Event::Wake).0.len(), 2);
}

#[test]
fn last_slot_no_wrap_and_exhaustion_is_role_local() {
    let mut c = cfg();
    c.from_slot = Slot(u64::MAX);
    let mut p = Boundary::new(c, &[]);
    let a = ballot(1, 0);
    p.start(0, a);
    p.quiet(10, client());
    p.quiet(10, client());
    p.quiet(10, vote(1, a, u64::MAX, vec![]));
    assert_eq!(
        slots(&p.turn(11, vote(2, a, u64::MAX, vec![])).0),
        [u64::MAX]
    );
    p.quiet(12, client());

    let top = ballot(u64::MAX, 2);
    assert!(Paxos::restore(NodeId(2), cfg(), &[saved(top)]).is_err());
    let mut p = Boundary::new(cfg(), &[]);
    p.turn(0, Event::Start);
    let (out, s) = p.turn(
        2,
        msg(
            2,
            Prepare {
                ballot: top,
                from_slot: Slot(0),
            },
        ),
    );
    assert_eq!((out.len(), s), (2, arm(11)));
    p.quiet(11, Event::Wake);
    let v = json!("v");
    let accept = msg(
        2,
        Accept {
            ballot: top,
            slot: Slot(0),
            value: v.clone(),
        },
    );
    assert_eq!(p.turn(12, accept.clone()).0.len(), 2);
    assert_eq!(p.turn(13, accept).0.len(), 1);
    assert!(matches!(
        &p.turn(
            14,
            msg(
                2,
                Chosen {
                    ballot: top,
                    slot: Slot(0),
                    value: v
                }
            )
        )
        .0[..],
        [Desire::Commit { .. }]
    ));
    let low = json!(Record::Promised {
        ballot: ballot(u64::MAX, 0),
        from_slot: Slot(0)
    });
    let mut n = Paxos::restore(NodeId(2), cfg(), &[low]).unwrap();
    let mut out = vec![];
    for (t, e) in [(0, Event::Start), (31, Event::Wake)] {
        n.receive(
            &mut Context::new(NodeId(2), &mut out),
            &Input {
                to: NodeId(2),
                input_id: InputId(t),
                observed_at: LocalTime(t),
                event: e,
            },
        );
    }
    assert_eq!(out[0], Desire::Save { record: saved(top) });
}

#[test]
fn due_heartbeat_cannot_be_stolen_by_message_or_preserve_expired_p2() {
    let a = ballot(1, 0);
    let mut p = Boundary::new(cfg(), &[]);
    p.start(0, a);
    p.quiet(10, vote(1, a, 0, vec![]));
    p.turn(11, vote(2, a, 0, vec![]));
    p.turn(12, client()); // P2 at 20
    p.quiet(13, ack(0, a, 0));
    assert_eq!(p.turn(15, Event::Wake).1, arm(19));
    assert_eq!(p.turn(19, Event::Wake).1, arm(20));
    assert_eq!(p.turn(20, ack(1, a, 0)).1, arm(23));
    assert_eq!(p.turn(23, client()).1, None);
    assert_eq!(p.turn(23, Event::Wake).1, arm(27));
    let b = ballot(2, 2);
    let (out, s) = p.turn(
        27,
        msg(
            2,
            Accept {
                ballot: b,
                slot: Slot(2),
                value: json!("new"),
            },
        ),
    );
    assert_eq!(s, arm(36));
    assert!(
        matches!(&out[..],[Desire::Save{record:r},Desire::Save{record:a},Desire::Send{message:m,..}]
        if r["record"]=="promised" && a["record"]=="accepted" && m["type"]=="accepted")
    );
    p.quiet(28, ack(1, a, 1));
    let (out, s) = p.turn(36, Event::Wake);
    assert_eq!(s, arm(44));
    assert_eq!(
        out[0],
        Desire::Save {
            record: saved(ballot(3, 0))
        }
    );
}

#[test]
fn split_roles_do_not_turn_wrong_role_testimony_into_grace() {
    let mut p = Boundary::new(cases::cell("P.sparse.0000").unwrap().config(), &[]);
    assert_eq!(p.turn(0, Event::Start).1, arm(9));
    let b = ballot(8, 1);
    p.quiet(
        1,
        msg(
            1,
            Prepare {
                ballot: b,
                from_slot: Slot(0),
            },
        ),
    );
    p.quiet(2, nack(ballot(1, 0), b)); // 1 is a proposer, not an acceptor
    p.quiet(
        3,
        msg(
            3,
            Heartbeat {
                ballot: ballot(99, 3),
            },
        ),
    );
    let (out, _) = p.turn(9, Event::Wake);
    assert_eq!(
        out[0],
        Desire::Save {
            record: saved(ballot(1, 0))
        }
    );
}
