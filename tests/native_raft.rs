//! Native discrimination probes. The short histories use the idle membership
//! and network, not its script. They cannot make a bounded progress claim.
use quorum::{
    Context, Desire, NodeId, Simulator, progress,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape,
    time::{Input, Node, Schedule},
};
use serde_json::{Value, json};
use std::io;

const A: NodeId = NodeId(0);
const B: NodeId = NodeId(1);
const C: NodeId = NodeId(2);
const NAME: &str = "R.idle.0000";

fn start(change: Change) -> Simulator {
    let header = scenarios::header(NAME).unwrap();
    let mut w = Simulator::timed(header, Box::new(io::sink()), move |s, r| {
        Ok(Box::new(Probe {
            inner: scenarios::timed_factory(s, r)?,
            change,
        }))
    })
    .unwrap();
    w.spawn_all().unwrap();
    let row = include_str!("../src/raft_time/raft-b.jsonl")
        .lines()
        .find(|s| s.contains("\"R.idle.0000\""))
        .unwrap();
    w.open_interval(&tape::hash(row.as_bytes())).unwrap();
    w
}

#[derive(Clone, Copy, Debug)]
enum Path {
    Contact(u64),
    Vote,
    Append,
    Delayed,
}

fn path(which: Path) -> Tape {
    let mut w = start(Change::None);
    match which {
        Path::Contact(age) => {
            // Last contact at 1 is 21, at 2 it is 45. Equal logs.
            // Wake at 51 or one advance later, request at 52 or 53.
            w.run(21).unwrap();
            w.partition(A, B, 80).unwrap();
            w.run(45).unwrap();
            w.crash(A).unwrap();
            if age == 8 {
                w.run(50).unwrap();
                w.pause(B).unwrap();
                w.step().unwrap();
                w.resume(B).unwrap();
            }
            w.run(54).unwrap();
        }
        Path::Vote | Path::Delayed => {
            // Send real requests at 18, then kill their owner. In Vote, 2
            // adopts term 1 at 19. Its reply at 32 tells 1 the term. At 61
            // the held request reaches 1 after its next poll but before the
            // positive reply. In Delayed, 2 answers the poll first; the
            // intervening vote at 2 cannot revoke that earlier testimony.
            w.run(18).unwrap();
            w.partition(A, B, 43).unwrap();
            if matches!(which, Path::Delayed) {
                w.partition(A, C, 14).unwrap();
            }
            w.crash(A).unwrap();
            w.run(if matches!(which, Path::Delayed) {
                32
            } else {
                62
            })
            .unwrap();
        }
        Path::Append => {
            // The same-term leader contact reaches 1 at 52, after its poll
            // at 51 and before the perfectly matching positive at 53.
            w.run(21).unwrap();
            w.partition(A, B, 31).unwrap();
            w.partition(A, C, 80).unwrap();
            w.run(53).unwrap();
        }
    }
    w.finalize("interrupted").unwrap();
    Tape::read(&tape::encode(w.rows())).unwrap()
}

fn dispatch<'a>(t: &'a Tape, at: u64, from: NodeId, to: NodeId, kind: &str) -> &'a tape::Event {
    t.rows
        .iter()
        .find(|r| {
            r.when == at
                && r.what == "dispatch"
                && r.why == "message"
                && r.fields["from"] == from.0
                && r.fields["to"] == to.0
                && r.fields["message"]["type"] == kind
        })
        .unwrap()
}

fn inspect(t: &Tape) -> Value {
    assert_eq!(
        replay::timed(t, Mode::Strict, scenarios::timed_factory)
            .unwrap()
            .uncertified_answers,
        0
    );
    let r = progress::examine(t).unwrap();
    assert_eq!(r["verdict"], "not_established");
    assert_eq!(r["trace"]["failures"], json!([]));
    r["trace"].clone()
}

#[test]
fn same_log_advisory_request_on_each_side_of_the_contact_edge() {
    for age in [7, 8] {
        let t = path(Path::Contact(age));
        let trace = inspect(&t);
        let last = dispatch(&t, 45, A, C, "append_entries");
        let request = dispatch(&t, 45 + age, B, C, "pre_vote");
        let reply = dispatch(&t, 46 + age, C, B, "pre_vote_response");
        assert_eq!(request.when - last.when, age);
        assert_eq!(
            request.fields["message"]["round"]["last"],
            json!({"term":1,"index":0})
        );
        assert_eq!(reply.fields["message"]["granted"], age == 8);
        assert_eq!(trace["real_self_votes"].get("1").is_some(), age == 8);
    }
}

#[test]
fn a_matching_grant_can_arrive_after_a_vote_or_append_closed_its_round() {
    for (p, at, kind) in [
        (Path::Vote, 61, "request_vote"),
        (Path::Append, 52, "append_entries"),
    ] {
        let t = path(p);
        let trace = inspect(&t);
        let preceding = dispatch(&t, at, A, B, kind);
        assert_eq!(preceding.fields["message"]["term"], 1);
        let reply = dispatch(&t, at + 1, C, B, "pre_vote_response");
        let m = &reply.fields["message"];
        assert_eq!(m["granted"], true);
        assert_eq!(m["round"]["prospective"], 2);
        assert_eq!(
            m["round"],
            dispatch(&t, at, B, C, "pre_vote").fields["message"]["round"]
        );
        assert!(
            trace["ignored_positive_replies"]
                .as_array()
                .unwrap()
                .contains(&json!(reply.seq + 1))
        );
        assert!(trace["real_self_votes"].get("1").is_none());
    }
}

#[test]
fn a_vote_at_the_sender_cannot_revoke_a_grant_already_in_flight() {
    let t = path(Path::Delayed);
    let trace = inspect(&t);
    let reply = dispatch(&t, 32, C, B, "pre_vote_response");
    assert_eq!(reply.fields["message"]["term"], 0);
    assert_eq!(reply.fields["message"]["granted"], true);
    let request = dispatch(&t, 32, A, C, "request_vote");
    let vote = t
        .rows
        .iter()
        .find(|r| {
            r.what == "result"
                && r.why == "save"
                && r.fields["parent_input_id"] == request.fields["input_id"]
                && r.fields["record"]["record"] == "voted_for"
        })
        .unwrap();
    assert!(vote.seq < reply.seq);
    let key = reply.fields["input_id"].to_string();
    assert!(trace["real_election_support"][key].is_number());
    assert_eq!(trace["real_self_votes"]["1"].as_array().unwrap().len(), 1);
}

// Test-only corruptions of an answer, before ordinary admission. No edited
// tape, altered network, private-state read or production profile switch.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    None,
    Token,
    OtherVote,
    Follower,
}
struct Probe {
    inner: Box<dyn Node>,
    change: Change,
}
impl Node for Probe {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let mut out = vec![];
        let schedule = self
            .inner
            .receive(&mut Context::new(input.to, &mut out), input);
        for effect in out {
            match effect {
                Desire::Send { to, mut message } => {
                    if self.change == Change::Token
                        && input.to == A
                        && message["type"] == "pre_vote"
                    {
                        message["round"]["token"] = json!(0);
                    }
                    if self.change == Change::Follower
                        && input.to == B
                        && message["type"] == "request_vote_response"
                        && message["granted"] == true
                    {
                        ctx.send(
                            to,
                            json!({"type":"append_entries","leader":B,"term":message["term"],
                            "prev":{"term":0,"index":-1},"entries":[],"leader_commit":-1}),
                        );
                    }
                    ctx.send(to, message);
                }
                Desire::Save { mut record } => {
                    if self.change == Change::OtherVote
                        && input.to == B
                        && record["record"] == "voted_for"
                        && record["voted_for"] == A.0
                    {
                        record["voted_for"] = json!(C);
                    }
                    ctx.save(record);
                }
                Desire::Commit { slot, entry } => ctx.commit(slot, entry),
            }
        }
        schedule
    }
}

fn faulty(change: Change) -> Tape {
    let mut w = start(change);
    w.run(603).unwrap();
    w.finalize("horizon").unwrap();
    Tape::read(&tape::encode(w.rows())).unwrap()
}

#[test]
fn an_unbacked_vote_an_unrelated_token_and_an_unauthorized_sender_are_not_service() {
    for (change, reason) in [
        (Change::Token, "incorrect advisory round"),
        (Change::OtherVote, "unbacked_grant"),
        (
            Change::Follower,
            "unsupported leader, previous entry or commit boundary",
        ),
    ] {
        let t = faulty(change);
        let replay = replay::timed(&t, Mode::Strict, |s, r| {
            Ok(Box::new(Probe {
                inner: scenarios::timed_factory(s, r)?,
                change,
            }))
        })
        .unwrap();
        assert_eq!(replay.uncertified_answers, 0);
        assert!(replay::timed(&t, Mode::Strict, scenarios::timed_factory).is_err());
        let r = progress::examine(&t).unwrap();
        assert_eq!(r["premises"]["status"], "established");
        assert_eq!(r["verdict"], "trace_miss", "{change:?}");
        assert!(
            r["trace"]["failures"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f["reason"] == reason || f.get(reason).is_some()),
            "{change:?}"
        );
    }
}
