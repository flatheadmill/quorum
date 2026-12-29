//! The desk didn't know at 34. What does that tell Ada at 102?
#[path = "support/pages.rs"]
mod pages;
use quorum::{
    NodeId, Result, Simulator,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape,
};
use serde_json::{Value, json};

const ZERO: NodeId = NodeId(0);
const ONE: NodeId = NodeId(1);
const TWO: NodeId = NodeId(2);
const ADA: NodeId = NodeId(3);
const VIA: NodeId = NodeId(4);

fn name(n: u64) -> Value {
    json!({"customer":"Ada","order":n})
}

fn order(n: u64) -> Value {
    json!({"name":name(n),"work":"regular"})
}

fn film(protocol: &str, desk: NodeId, second_lookup: u64) -> Result<Tape> {
    let mut h = scenarios::header(&format!("come-back-{protocol}-held"))?;
    h.scenario = format!("late-unknown-{protocol}-{}-{second_lookup}", desk.0);
    for n in &mut h.nodes {
        if n.node == ZERO {
            n.config.as_object_mut().unwrap().remove("office");
        }
        if n.node == desk {
            n.config["office"] = json!(VIA);
        }
        if n.node == VIA {
            n.config["desk"] = json!(desk);
        }
    }
    let mut s = Simulator::timed(h, Box::new(std::io::sink()), scenarios::timed_factory)?;
    let lookup = |n| json!({"lookup":name(n),"lookup_via":VIA});
    let retry = |n| json!({"retry":name(n),"at":ONE});
    s.spawn_all()?;
    s.run(26)?;
    s.partition(TWO, ZERO, 8)?;
    s.client_message(ADA, order(1))?;
    s.run(29)?;
    s.crash(ADA)?;
    s.crash(ZERO)?;
    s.run(30)?; // Original reply drops. Ask before the desks can help one another.
    for from in [ZERO, ONE, TWO] {
        for to in [ZERO, ONE, TWO] {
            if from != to {
                s.partition(from, to, 8)?;
            }
        }
    }
    s.run(31)?;
    s.recover(ZERO)?;
    s.recover(ADA)?;
    s.partition(ADA, ZERO, 60)?; // A2 can't reach Zero until 91.
    s.client_message(ADA, order(2))?;
    s.client_message(ADA, lookup(1))?;
    s.run(32)?;
    s.client_message(ADA, lookup(second_lookup))?;
    s.run(35)?;
    s.partition(VIA, ADA, 67)?; // Only the second answer is still on the road.
    s.run(56)?;
    s.client_message(ADA, retry(1))?;
    s.run(90)?;
    assert!(s.pending().iter().any(|e| e.from == ADA
        && e.to == ZERO
        && e.payload == json!({"attempt":8,"submit":order(2)})));
    assert!(
        s.pending().iter().any(|e| e.from == VIA
            && e.to == ADA
            && e.send_tick == 35
            && e.payload["attempt"] == 10)
    );
    s.run(101)?;
    s.client_message(ADA, retry(2))?;
    s.run(103)?;
    s.finalize("horizon")?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(
        replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
        0
    );
    assert_eq!(pages::check(&t), Ok(()));
    assert_eq!(
        t.projection.persistent[&ADA][3]["checking"]["lookup"],
        name(second_lookup)
    );
    Ok(t)
}

// Ask again about A1 rather than remove a turn. Even the input numbers
// used in Raft pre-votes should agree after the roads reopen at 38.
fn desk_results(t: &Tape) -> Vec<&tape::Event> {
    t.rows
        .iter()
        .filter(|r| {
            r.what == "result"
                && r.fields["node"].as_i64().unwrap() < 3
                && (r.why != "send" || r.fields["to"].as_i64().unwrap() < 3)
        })
        .collect()
}

#[test]
fn late_unknown_neither_revokes_the_ticket_nor_spends_the_retry() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        for desk in [ZERO, ONE] {
            let t = film(protocol, desk, 2)?;
            let control = film(protocol, desk, 1)?;
            assert_eq!(desk_results(&t), desk_results(&control));
            let unknown = json!({"attempt":10,"unknown":name(2)});
            assert!(t.rows.iter().any(|r| r.when == 34
                && r.what == "result"
                && r.why == "send"
                && r.fields["outcome"] == "fulfilled"
                && r.fields["node"] == desk.0
                && r.fields["to"] == VIA.0
                && r.fields["message"] == unknown));
            let notes: Vec<_> = t
                .rows
                .iter()
                .filter(|r| {
                    r.what == "result"
                        && r.why == "save"
                        && r.fields["node"] == ADA.0
                        && r.fields["outcome"] == "fulfilled"
                })
                .map(|r| (r.when, &r.fields["record"]))
                .collect();
            // One has A1's page in Paxos, only a log entry in Raft.
            let one = json!({"number":1,"order":order(1)});
            let two = json!({"number":2,"order":order(2)});
            let retry = json!({"attempt":11,"ticket":one});
            if protocol == "raft" && desk == ONE {
                assert_eq!(
                    notes[4],
                    (35, &json!({"unknown":{"attempt":9,"unknown":name(1)}}))
                );
                assert_eq!(notes[6], (58, &json!({"accepted":retry})));
            } else {
                assert_eq!(
                    notes[4],
                    (35, &json!({"accepted":{"attempt":9,"ticket":one}}))
                );
                assert_eq!(notes[6], (58, &json!({"duplicate":retry})));
            }
            assert_eq!(
                notes[7..],
                [
                    (94, &json!({"accepted":{"attempt":8,"ticket":two}})),
                    (
                        101,
                        &json!({"retrying":{"at":ONE,"request":{"attempt":12,"submit":order(2)}}})
                    ),
                    (102, &json!({"unknown":unknown})),
                    (103, &json!({"duplicate":{"attempt":12,"ticket":two}})),
                ]
            );
        }
    }
    Ok(())
}
