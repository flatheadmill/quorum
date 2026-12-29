//! Bob always writes first. Only the road to Zero changes.
use quorum::{
    NodeId, Result, Simulator,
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
        s.finalize("horizon")?;
        let t = read(&s)?;
        let one = json!({"number":1,"order":regular});
        let two = json!({"number":2,"order":bob});
        let ada = &t.projection.persistent[&ADA];
        assert_eq!(
            ada[2..],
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
