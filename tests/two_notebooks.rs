//! Independent attempts, one book.
#[path = "support/pages.rs"]
mod pages;
use quorum::{
    Desire, Incarnation, NodeId, Result, Simulator,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape,
    time::Event,
};
use serde_json::{Value, json};
use std::io;

const ZERO: NodeId = NodeId(0);
const ONE: NodeId = NodeId(1);
const TWO: NodeId = NodeId(2);
const ADA: NodeId = NodeId(3);
const BOB: NodeId = NodeId(5);

fn order(who: &str, work: &str) -> Value {
    json!({"name":{"customer":who,"order":1},"work":work})
}

fn read(s: &Simulator) -> Result<Tape> {
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(pages::check(&t), Ok(()));
    assert!(t.projection.finalized);
    assert_eq!(
        replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
        0
    );
    for spec in &t.projection.header.as_ref().unwrap().nodes {
        scenarios::timed_factory(spec, &t.projection.persistent[&spec.node])?;
    }
    Ok(t)
}

fn pages(records: &[Value]) -> Vec<Value> {
    records
        .iter()
        .filter_map(|r| r.get("published").cloned())
        .collect()
}

// Compare what the customer could see, not the bench's serial numbers.
fn notebook(t: &Tape, at: NodeId, ticket: &Value, asked: u64, heard: u64) {
    let order = &ticket["order"];
    let reply = json!({"attempt":7,"ticket":ticket});
    let inputs: Vec<_> = t
        .projection
        .timed_inputs
        .values()
        .filter(|i| i.to == at)
        .map(|i| (i.observed_at.0, i.event.clone()))
        .collect();
    assert_eq!(
        inputs,
        [
            (0, Event::Start),
            (asked, Event::Client(order.clone())),
            (
                heard,
                Event::Message {
                    from: ZERO,
                    payload: reply.clone()
                }
            ),
        ]
    );
    assert_eq!(
        t.projection.persistent[&at],
        [
            json!({"asked":{"attempt":7,"submit":order}}),
            json!({"accepted":reply}),
        ]
    );
}

#[test]
fn first_sent_or_first_in_the_book() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        for first in ["ada", "bob"] {
            let name = format!("two-notebooks-{protocol}-{first}-first");
            let s = scenarios::capture(&name, Box::new(io::sink()))?;
            let t = read(&s)?;
            let ada_first = first == "ada";
            let ada = json!({"number":if ada_first {1} else {2},"order":order("Ada","regular")});
            let bob = json!({"number":if ada_first {2} else {1},"order":order("Bob","regular")});
            notebook(&t, ADA, &ada, 26, 30);
            notebook(&t, BOB, &bob, 25, if ada_first { 31 } else { 29 });

            let (early, late, at) = if ada_first {
                (ADA, BOB, 27)
            } else {
                (BOB, ADA, 26)
            };
            let mut paths = vec![];
            for r in &t.rows {
                let f = &r.fields;
                let (direction, customer) = match (r.what.as_str(), r.why.as_str()) {
                    ("dispatch", "message") if f["to"] == ZERO.0 => ("in", r.get("from")?),
                    ("result", "send") if f["node"] == ZERO.0 => ("out", r.get("to")?),
                    _ => continue,
                };
                if matches!(customer, ADA | BOB) {
                    assert_eq!(f["message"]["attempt"], 7);
                    paths.push((r.when, direction, customer));
                }
            }
            assert_eq!(
                paths,
                [
                    (at, "in", early),
                    (at + 1, "in", late),
                    (at + 2, "out", early),
                    (at + 3, "out", late),
                ]
            );
            let mut expected = vec![];
            if protocol == "raft" {
                expected.push(json!({"slot":0,"ticket":null}));
            }
            for ticket in if ada_first {
                [&ada, &bob]
            } else {
                [&bob, &ada]
            } {
                expected.push(json!({"slot":expected.len(),"ticket":ticket}));
            }
            for desk in [ZERO, ONE, TWO] {
                assert_eq!(pages(&t.projection.persistent[&desk]), expected);
            }
        }
    }
    Ok(())
}

// A retry can get into the log before the desk has a binding. Does
// answering it have to wait for that second copy to come round?
#[test]
fn one_order_in_two_slots() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let mut h = scenarios::header(&format!("two-notebooks-{protocol}-ada-first"))?;
        h.scenario = format!("one-order-in-two-slots-{protocol}");
        let mut s = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory)?;
        s.spawn_all()?;
        let a1 = order("Ada", "regular");
        let b1 = order("Bob", "regular");
        let b2 = json!({"name":{"customer":"Bob","order":2},"work":"regular"});
        s.run(26)?;
        s.client_message(ADA, &a1)?;
        s.run(27)?;
        s.partition(ZERO, ADA, 18)?; // Hold both answers until 45.
        s.client_message(BOB, &b1)?;
        s.client_message(ADA, json!({"retry":a1["name"],"at":ZERO}))?;
        s.run(36)?;

        let one = json!({"number":1,"order":a1});
        let two = json!({"number":2,"order":b1});
        let three = json!({"number":3,"order":b2});
        let mut book = vec![];
        if protocol == "raft" {
            book.push(json!({"slot":0,"ticket":null}));
        }
        let first_slot = book.len();
        for ticket in [&one, &two, &one] {
            book.push(json!({"slot":book.len(),"ticket":ticket}));
        }
        for desk in [ZERO, ONE, TWO] {
            assert_eq!(pages(&s.persistent()[&desk]), book);
        }
        s.client_message(BOB, &b2)?;
        s.run(44)?;
        assert_eq!(s.persistent()[&ADA].len(), 2);
        let bob = &s.persistent()[&BOB];
        assert_eq!(bob[1], json!({"accepted":{"attempt":7,"ticket":two}}));
        assert_eq!(bob[3], json!({"accepted":{"attempt":8,"ticket":three}}));
        s.run(45)?;
        s.finalize("horizon")?;
        let t = read(&s)?;
        book.push(json!({"slot":book.len(),"ticket":three}));
        for desk in [ZERO, ONE, TWO] {
            assert_eq!(pages(&t.projection.persistent[&desk]), book);
        }

        // Both letters left on the FIRST page's turn. Neither the
        // repeated page nor the new order supplies another answer.
        let results = || {
            t.rows.iter().filter(|r| {
                r.what == "result"
                    && r.fields["node"] == ZERO.0
                    && r.fields["outcome"] == "fulfilled"
            })
        };
        let first = results()
            .find(|r| r.why == "save" && r.fields["record"]["published"]["slot"] == first_slot)
            .unwrap();
        let second_copy = results()
            .find(|r| r.why == "commit" && r.fields["slot"] == first_slot + 2)
            .unwrap();
        let replies: Vec<_> = results()
            .filter(|r| r.why == "send" && r.fields["to"] == ADA.0)
            .map(|r| {
                assert!(first.seq < r.seq && r.seq < second_copy.seq);
                assert_eq!(r.fields["parent_input_id"], first.fields["parent_input_id"]);
                r.fields["message"].clone()
            })
            .collect();
        assert_eq!(
            replies,
            [
                json!({"attempt":7,"ticket":one}),
                json!({"attempt":8,"ticket":one})
            ]
        );
        assert_eq!(
            t.projection.persistent[&ADA][2..],
            [
                json!({"accepted":replies[0]}),
                json!({"duplicate":replies[1]}),
            ]
        );
    }
    Ok(())
}

// As in Competing Offers (Apart), but let the refusal through first.
// The next caller at One brings the refused work and his own attempt 7.
#[test]
fn the_next_number_is_bobs() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let mut h = scenarios::header(&format!("two-notebooks-{protocol}-ada-first"))?;
        h.scenario = format!("refusal-before-bob-{protocol}");
        let mut s = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory)?;
        s.spawn_all()?;
        let regular = order("Ada", "regular");
        let rush = order("Ada", "rush");
        let bob = order("Bob", "rush");
        s.run(25)?;
        s.client_message(ADA, json!({"offer":rush,"at":ONE}))?;
        s.run(26)?;
        s.partition(ZERO, ADA, 13)?;
        s.client_message(ADA, json!({"offer":regular,"at":ZERO}))?;
        s.run(46)?;
        s.crash(ZERO)?;
        s.run(86)?;
        let before = pages(&s.persistent()[&ONE]);
        s.client_message(BOB, json!({"offer":bob,"at":ONE}))?;
        s.run(100)?;
        // A page that issued no number and a later customer must not
        // change the binding One recovers for Ada.
        s.crash(ONE)?;
        s.partition(TWO, ONE, 10)?;
        s.recover(ONE)?;
        s.client_message(ADA, json!({"retry":regular,"at":ONE}))?;
        s.run(102)?;
        s.finalize("horizon")?;
        let t = read(&s)?;
        let one = json!({"number":1,"order":regular});
        let two = json!({"number":2,"order":bob});
        let ada = &t.projection.persistent[&ADA];
        assert_eq!(
            ada[2..4],
            [
                json!({"refused":{"attempt":7,"conflict":rush}}),
                json!({"accepted":{"attempt":8,"ticket":one}}),
            ]
        );
        assert_eq!(
            t.projection.persistent[&BOB],
            [
                json!({"offered":{"at":ONE,"request":{"attempt":7,"submit":bob}}}),
                json!({"accepted":{"attempt":7,"ticket":two}}),
            ]
        );
        let retry = json!({"attempt":9,"submit":regular});
        let answer = json!({"attempt":9,"ticket":one});
        assert_eq!(
            ada[4..],
            [
                json!({"retrying":{"at":ONE,"request":retry}}),
                json!({"duplicate":answer})
            ]
        );
        let p = &t.projection;
        let turns: Vec<_> = p
            .timed_inputs
            .values()
            .filter(|i| i.to == ONE && p.answers[&i.input_id].incarnation == Incarnation(1))
            .collect();
        assert_eq!(turns.len(), 2, "{turns:?}");
        assert_eq!(turns[0].event, Event::Start);
        assert_eq!(
            turns[1].event,
            Event::Message {
                from: ADA,
                payload: retry
            }
        );
        let turn = &p.answers[&turns[1].input_id];
        assert_eq!(turn.schedule, None);
        assert_eq!(turn.desires.len(), 1);
        assert_eq!(
            turn.desires[0].1,
            Desire::Send {
                to: ADA,
                message: answer
            }
        );
        let prior = if protocol == "paxos" {
            vec![
                json!({"slot":0,"ticket":one}),
                json!({"slot":1,"conflict":rush}),
            ]
        } else {
            vec![
                json!({"slot":0,"ticket":null}),
                json!({"slot":1,"ticket":one}),
                json!({"slot":2,"ticket":null}),
            ]
        };
        assert_eq!(before, prior);
        let mut expected = prior;
        expected.push(json!({"slot":expected.len(),"ticket":two}));
        for desk in [ONE, TWO] {
            assert_eq!(pages(&t.projection.persistent[&desk]), expected);
        }
    }
    Ok(())
}
