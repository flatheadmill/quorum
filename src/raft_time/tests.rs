use super::{
    cases,
    policy::{Profile, Raft},
    wire::*,
};
use crate::{
    Context, Desire, InputId, NodeId,
    time::{Event, Input, LocalTime, Node, Schedule},
};
use serde_json::{Value, json};

fn node(id: i32, count: i32) -> Raft {
    Raft::restore(
        NodeId(id),
        &(0..count).map(NodeId).collect::<Vec<_>>(),
        Profile::Frozen,
        &[],
    )
    .unwrap()
}
fn answer(
    r: &mut Raft,
    to: i32,
    now: u64,
    id: u64,
    event: Event,
) -> (Vec<Desire>, Option<Schedule>) {
    let mut out = vec![];
    let to = NodeId(to);
    let arm = r.receive(
        &mut Context::new(to, &mut out),
        &Input {
            to,
            observed_at: LocalTime(now),
            input_id: InputId(id),
            event,
        },
    );
    (out, arm)
}
fn msg(from: i32, m: Message) -> Event {
    Event::Message {
        from: NodeId(from),
        payload: json!(m),
    }
}
fn arm(t: u64) -> Option<Schedule> {
    Some(Schedule {
        deadline: Some(LocalTime(t)),
    })
}
fn sent(d: &Desire) -> Message {
    let Desire::Send { message, .. } = d else {
        panic!("not a send")
    };
    serde_json::from_value(message.clone()).unwrap()
}
fn poll(d: &Desire) -> Round {
    let Message::PreVote { round } = sent(d) else {
        panic!("not a poll")
    };
    round
}
fn grant(n: i32, round: Round, term: u64) -> Event {
    msg(
        n,
        Message::PreVoteResponse {
            term,
            voter: NodeId(n),
            round,
            granted: true,
        },
    )
}

#[test]
fn five_members_cannot_pool_advisory_votes_across_transmissions() {
    let mut r = node(0, 5);
    assert_eq!(
        answer(&mut r, 0, 1001, 0, Event::Start),
        (vec![], arm(1017))
    );
    let (out, s) = answer(&mut r, 0, 1017, 303, Event::Wake);
    assert_eq!(out.len(), 4);
    assert_eq!(s, arm(1033));
    let old = poll(&out[0]);
    assert_eq!(old.token, InputId(303));
    assert_eq!(answer(&mut r, 0, 1018, 4, grant(1, old, 0)), (vec![], None));
    let (out, _) = answer(&mut r, 0, 1033, 7, Event::Wake);
    let new = poll(&out[0]);
    assert_eq!(
        new,
        Round {
            token: InputId(7),
            ..old
        }
    );
    for (i, m) in [
        grant(1, old, 0),
        grant(2, new, 0),
        grant(2, new, 0),
        grant(
            3,
            Round {
                candidate: NodeId(4),
                ..new
            },
            0,
        ),
        grant(
            3,
            Round {
                prospective: 2,
                ..new
            },
            0,
        ),
        grant(
            3,
            Round {
                last: Position { index: 0, term: 1 },
                ..new
            },
            0,
        ),
        grant(7, new, 8),
        grant(0, new, 8),
        msg(
            3,
            Message::PreVoteResponse {
                term: 8,
                voter: NodeId(1),
                round: new,
                granted: true,
            },
        ),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(answer(&mut r, 0, 1034, 10 + i as u64, m), (vec![], None));
    }
    let (out, s) = answer(&mut r, 0, 1049, 30, grant(3, new, 0));
    assert_eq!(s, arm(1065));
    assert_eq!(
        out[0],
        Desire::Save {
            record: json!({"record":"current_term","term":1})
        }
    );
    assert_eq!(
        out[1],
        Desire::Save {
            record: json!({"record":"voted_for","term":1,"voted_for":0})
        }
    );
    assert_eq!(out.len(), 6);
    assert!(
        out[2..]
            .iter()
            .all(|d| matches!(sent(d), Message::RequestVote { term: 1, .. }))
    );
    let (out, s) = answer(&mut r, 0, 1050, 31, grant(1, old, 9));
    assert_eq!(s, None);
    assert_eq!(out.len(), 2);
    assert_eq!(
        out[1],
        Desire::Save {
            record: json!({"record":"cleared_vote","term":9})
        }
    );
    assert_eq!(
        answer(&mut r, 0, 1051, 32, grant(4, new, 0)),
        (vec![], None)
    );
}

#[test]
fn declared_profile_cannot_be_substituted() {
    let mut h = cases::header("R.stale.0000").unwrap();
    h.nodes[0].config["profile"] = json!("old_reset");
    assert!(cases::construct(&h.nodes[0], &[]).is_err());
    assert_eq!(cases::names().count(), 1139);
    for v in [Value::Null, json!(["noop"]), json!({"type":"noop"})] {
        let e: Entry = serde_json::from_value(json!(["cmd", v])).unwrap();
        assert_eq!(e, Entry::Command(v));
    }
}

fn append(term: u64, prev: Position, entries: Vec<(u64, Entry)>, leader_commit: i64) -> Event {
    msg(
        1,
        Message::AppendEntries {
            term,
            leader: NodeId(1),
            prev,
            entries,
            leader_commit,
        },
    )
}
fn request(t: u64) -> Event {
    msg(
        2,
        Message::PreVote {
            round: Round {
                candidate: NodeId(2),
                token: InputId(903),
                prospective: t,
                last: Position::of(&[]),
            },
        },
    )
}
fn granted(out: &[Desire]) -> bool {
    let [d] = out else {
        panic!("unexpected answer")
    };
    let Message::PreVoteResponse { granted, .. } = sent(d) else {
        panic!("not an advisory reply")
    };
    granted
}
#[test]
fn contact_and_vote_and_election_are_three_different_clocks() {
    let mut r = node(0, 3);
    answer(&mut r, 0, 50, 1, Event::Start);
    let (out, s) = answer(
        &mut r,
        0,
        60,
        2,
        append(1, Position { index: 3, term: 1 }, vec![], -1),
    );
    assert_eq!(s, arm(76));
    assert!(matches!(
        sent(&out[2]),
        Message::AppendEntriesResponse { success: false, .. }
    ));
    let v = msg(
        1,
        Message::RequestVote {
            term: 2,
            candidate: NodeId(1),
            last: Position::of(&[]),
        },
    );
    let (out, s) = answer(&mut r, 0, 66, 3, v.clone());
    assert_eq!(s, arm(82));
    assert_eq!(
        out[2],
        Desire::Save {
            record: json!({"record":"voted_for","term":2,"voted_for":1})
        }
    );
    assert!(matches!(
        sent(&out[3]),
        Message::RequestVoteResponse { granted: true, .. }
    ));
    for (now, t, expected) in [(67, 3, false), (68, 3, true), (69, 2, false), (82, 3, true)] {
        let (out, s) = answer(&mut r, 0, now, now, request(t));
        assert_eq!(granted(&out), expected);
        assert_eq!(s, None);
    }
    // A later queued valid vote supersedes that due registration.
    let (out, s) = answer(&mut r, 0, 82, 84, v.clone());
    assert_eq!(out.len(), 2);
    assert_eq!(s, arm(98));
    assert_eq!(answer(&mut r, 0, 82, 85, v).1, None);
    let stale = msg(
        1,
        Message::RequestVote {
            term: 1,
            candidate: NodeId(1),
            last: Position::of(&[]),
        },
    );
    let (out, s) = answer(&mut r, 0, 98, 86, stale);
    assert_eq!(s, None);
    assert!(matches!(
        sent(&out[0]),
        Message::RequestVoteResponse { granted: false, .. }
    ));
    assert_eq!(answer(&mut r, 0, 98, 87, Event::Wake).1, arm(114));
}

fn leader() -> Raft {
    let mut r = node(0, 3);
    answer(&mut r, 0, 0, 0, Event::Start);
    let round = poll(&answer(&mut r, 0, 16, 1, Event::Wake).0[0]);
    answer(&mut r, 0, 18, 2, grant(1, round, 0));
    let (out, s) = answer(
        &mut r,
        0,
        20,
        3,
        msg(
            1,
            Message::RequestVoteResponse {
                term: 1,
                voter: NodeId(1),
                granted: true,
            },
        ),
    );
    assert_eq!(s, arm(24));
    assert_eq!(
        out[0],
        Desire::Save {
            record: json!({"record":"tagged_log_append","term":1,"entry":["noop"]})
        }
    );
    for d in &out[1..] {
        let Message::AppendEntries { prev, entries, .. } = sent(d) else {
            panic!()
        };
        assert_eq!(prev.index, -1);
        assert_eq!(entries, vec![(1, Entry::Noop)]);
    }
    r
}

#[test]
fn leadership_noop_match_monotonicity_and_step_down() {
    let mut r = leader();
    assert!(!granted(&answer(&mut r, 0, 21, 4, request(2)).0));
    let (out, s) = answer(&mut r, 0, 21, 5, Event::Client(json!(["noop"])));
    assert_eq!(s, None);
    assert_eq!(out.len(), 3);
    assert_eq!(
        out[0],
        Desire::Save {
            record: json!({"record":"tagged_log_append","term":1,"entry":["cmd",["noop"]]})
        }
    );
    let ack = |success, match_index| {
        msg(
            1,
            Message::AppendEntriesResponse {
                term: 1,
                follower: NodeId(1),
                success,
                match_index,
            },
        )
    };
    let (out, _) = answer(&mut r, 0, 22, 6, ack(true, 1));
    assert_eq!(out.len(), 2);
    assert_eq!(answer(&mut r, 0, 23, 7, ack(true, 0)), (vec![], None));
    let (out, s) = answer(&mut r, 0, 24, 8, Event::Wake);
    assert_eq!(s, arm(28));
    assert!(matches!(
        sent(&out[0]),
        Message::AppendEntries {
            prev: Position { index: 1, .. },
            ..
        }
    ));
    let (out, _) = answer(&mut r, 0, 25, 9, ack(false, -1));
    assert!(matches!(
        sent(&out[0]),
        Message::AppendEntries {
            prev: Position { index: 0, .. },
            ..
        }
    ));
    let stale = Round {
        token: InputId(1),
        prospective: 1,
        candidate: NodeId(0),
        last: Position::of(&[]),
    };
    let (out, s) = answer(&mut r, 0, 26, 10, grant(2, stale, 7));
    assert_eq!(s, arm(42));
    assert_eq!(out.len(), 2);
    assert_eq!(
        answer(&mut r, 0, 27, 11, Event::Client(json!(42))),
        (vec![], None)
    );
}

#[test]
fn restoration_rejects_untagged_records_and_inherits_no_clocks() {
    let members = [NodeId(0), NodeId(1), NodeId(2)];
    let term = json!({"record":"current_term","term":2});
    // In the historical raw vocabulary both values are legitimate user data.
    for value in [json!(["noop"]), json!(["cmd", "x"])] {
        let old = json!({"record":"log_append","term":1,"entry":value});
        assert!(Raft::restore(NodeId(0), &members, Profile::Frozen, &[term.clone(), old]).is_err());
    }
    for entry in [
        json!("x"),
        Value::Null,
        json!({"type":"noop"}),
        json!(["noop", 1]),
        json!(["cmd"]),
    ] {
        let raw = json!({"record":"tagged_log_append","term":1,"entry":entry});
        assert!(Raft::restore(NodeId(0), &members, Profile::Frozen, &[term.clone(), raw]).is_err());
    }
    let mut r = Raft::restore(
        NodeId(2),
        &members,
        Profile::Frozen,
        &[
            term,
            json!({"record":"tagged_log_append","term":1,"entry":["cmd","x"]}),
        ],
    )
    .unwrap();
    assert_eq!(answer(&mut r, 2, 7, 22, Event::Start), (vec![], arm(51)));
    let m = msg(
        1,
        Message::PreVote {
            round: Round {
                candidate: NodeId(1),
                token: InputId(14),
                prospective: 3,
                last: Position::of(&[]),
            },
        },
    );
    assert!(!granted(&answer(&mut r, 2, 8, 23, m).0));
    let (out, _) = answer(&mut r, 2, 51, 24, Event::Wake);
    let a = poll(&out[0]);
    let stale = Round {
        last: Position::of(&[]),
        ..a
    };
    assert_eq!(
        answer(&mut r, 2, 52, 25, grant(1, stale, 2)),
        (vec![], None)
    );
    assert_eq!(answer(&mut r, 2, 53, 26, grant(1, a, 2)).1, arm(97));
}

#[test]
fn old_prefix_alone_is_not_a_current_term_quorum() {
    let mut r = Raft::restore(
        NodeId(0),
        &[NodeId(0), NodeId(1), NodeId(2)],
        Profile::Frozen,
        &[
            json!({"record":"current_term","term":1}),
            json!({"record":"tagged_log_append","term":1,"entry":["cmd","x"]}),
        ],
    )
    .unwrap();
    answer(&mut r, 0, 0, 0, Event::Start);
    let (out, _) = answer(&mut r, 0, 16, 1, Event::Wake);
    let round = poll(&out[0]);
    answer(&mut r, 0, 18, 2, grant(1, round, 1));
    let (out, _) = answer(
        &mut r,
        0,
        20,
        3,
        msg(
            1,
            Message::RequestVoteResponse {
                term: 2,
                voter: NodeId(1),
                granted: true,
            },
        ),
    );
    assert_eq!(
        out[0],
        Desire::Save {
            record: json!({"record":"tagged_log_append","term":2,"entry":["noop"]})
        }
    );
    let ack = |i| {
        msg(
            1,
            Message::AppendEntriesResponse {
                term: 2,
                follower: NodeId(1),
                success: true,
                match_index: i,
            },
        )
    };
    assert_eq!(answer(&mut r, 0, 21, 4, ack(0)), (vec![], None));
    assert_eq!(
        answer(&mut r, 0, 22, 5, ack(1)).0,
        vec![
            Desire::Commit {
                slot: crate::Slot(0),
                entry: json!(["cmd", "x"])
            },
            Desire::Commit {
                slot: crate::Slot(1),
                entry: json!(["noop"])
            },
        ]
    );
}

#[test]
fn invalid_frames_cannot_poison_a_term_or_delay_a_wake() {
    let mut r = node(0, 3);
    answer(&mut r, 0, 0, 0, Event::Start);
    for (i,event) in [
        msg(1,Message::RequestVote{term:55,candidate:NodeId(2),last:Position::of(&[])}),
        msg(0,Message::RequestVoteResponse{term:55,voter:NodeId(0),granted:false}),
        msg(7,Message::RequestVoteResponse{term:55,voter:NodeId(7),granted:true}),
        append(55,Position{index:-1,term:3},vec![],-1),
        append(55,Position::of(&[]),vec![(56,Entry::Noop)],-1),
        Event::Message{from:NodeId(1),payload:json!({"type":"request_vote_response","term":55,"voter":1,"granted":true,"extra":1})},
    ].into_iter().enumerate() {
        assert_eq!(answer(&mut r,0,16,i as u64+1,event),(vec![],None));
    }
    let (out, s) = answer(&mut r, 0, 16, 7, Event::Wake);
    assert_eq!(s, arm(32));
    assert_eq!(poll(&out[0]).prospective, 1);
}

// Adapted from quorum-fable's transition probes. These are literal answers,
// not claims that the frozen timing families reach these states.
const EMPTY: Position = Position { term: 0, index: -1 };

fn real_request(candidate: i32, term: u64, last: Position) -> Event {
    msg(
        candidate,
        Message::RequestVote {
            candidate: NodeId(candidate),
            term,
            last,
        },
    )
}
fn refusal(term: u64) -> Event {
    msg(
        2,
        Message::RequestVoteResponse {
            voter: NodeId(2),
            term,
            granted: false,
        },
    )
}

fn delayed_after(intervening: Event, deadline: Option<Schedule>) {
    let mut r = node(0, 3);
    answer(&mut r, 0, 0, 0, Event::Start);
    answer(&mut r, 0, 5, 1, refusal(1));
    let (out, s) = answer(&mut r, 0, 16, 2, Event::Wake);
    assert_eq!(s, arm(32));
    let round = poll(&out[0]);
    assert_eq!((round.prospective, round.last), (2, EMPTY));
    let (out, s) = answer(&mut r, 0, 17, 3, intervening);
    assert_eq!(s, deadline);
    if deadline.is_some() {
        assert!(matches!(
            sent(out.last().unwrap()),
            Message::RequestVoteResponse { granted: true, .. }
                | Message::AppendEntriesResponse { success: true, .. }
        ));
    }
    assert_eq!(answer(&mut r, 0, 18, 4, grant(2, round, 1)), (vec![], None));
}

// A vote or an empty AppendEntries leaves both freshness fields unchanged.
#[test]
fn granting_a_real_vote_closes_the_advisory_round() {
    delayed_after(real_request(1, 1, EMPTY), arm(33));
}
#[test]
fn current_leader_contact_closes_the_advisory_round() {
    delayed_after(append(1, EMPTY, vec![], -1), arm(33));
}
// Closing and the independent recheck both suffice in these two cases.
#[test]
fn a_delay_across_a_term_change_invalidates_the_prospective_term() {
    delayed_after(refusal(2), None);
}
#[test]
fn a_delay_across_an_append_invalidates_the_last_position() {
    delayed_after(append(1, EMPTY, vec![(1, Entry::Noop)], -1), arm(33));
}

#[test]
fn a_lower_term_append_resets_neither_deadline_nor_contact() {
    let mut r = node(0, 3);
    answer(&mut r, 0, 0, 0, Event::Start);
    answer(&mut r, 0, 5, 1, refusal(2));
    let (out, s) = answer(&mut r, 0, 10, 2, append(1, EMPTY, vec![], -1));
    assert!(matches!(
        sent(&out[0]),
        Message::AppendEntriesResponse {
            success: false,
            term: 2,
            ..
        }
    ));
    assert_eq!(s, None);
    assert!(granted(&answer(&mut r, 0, 12, 3, request(3)).0));
    let (out, s) = answer(&mut r, 0, 16, 4, Event::Wake);
    assert_eq!((poll(&out[0]).prospective, s), (3, arm(32)));
}

#[test]
fn a_candidate_polls_again_on_expiry_without_reusing_its_token() {
    let mut r = node(0, 3);
    answer(&mut r, 0, 0, 0, Event::Start);
    let a = poll(&answer(&mut r, 0, 16, 5, Event::Wake).0[0]);
    let (real, s) = answer(&mut r, 0, 17, 6, grant(1, a, 0));
    assert_eq!((real.len(), s), (4, arm(33)));
    let (out, s) = answer(&mut r, 0, 33, 9, Event::Wake);
    assert_eq!((out.len(), s), (2, arm(49)));
    for d in out {
        assert_eq!(
            poll(&d),
            Round {
                prospective: 2,
                token: InputId(9),
                ..a
            }
        );
    }
}

#[test]
fn a_real_vote_checks_log_and_prior_vote_even_without_advisory_screening() {
    let mut r = node(0, 3);
    answer(&mut r, 0, 0, 0, Event::Start);
    answer(
        &mut r,
        0,
        2,
        1,
        append(1, EMPTY, vec![(1, Entry::Noop)], -1),
    );
    let equal = Position { term: 1, index: 0 };
    // A stale candidate can raise the term, not take the vote or delay
    // election. The same grant may be repeated but not transferred.
    for (at, from, last, expected, due) in [
        (3, 2, EMPTY, false, None),
        (4, 1, equal, true, arm(20)),
        (5, 2, equal, false, None),
        (6, 1, equal, true, arm(22)),
    ] {
        let (out, s) = answer(&mut r, 0, at, at, real_request(from, 2, last));
        assert_eq!(s, due);
        assert_eq!(
            sent(out.last().unwrap()),
            Message::RequestVoteResponse {
                term: 2,
                voter: NodeId(0),
                granted: expected
            }
        );
        if expected {
            assert_eq!(
                out[0],
                Desire::Save {
                    record: json!({"record":"voted_for","term":2,"voted_for":from})
                }
            );
        }
    }
}
