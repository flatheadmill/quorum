//! Can a desk that was current say no?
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

fn finish(mut s: Simulator) -> Result<Tape> {
    s.finalize("horizon")?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(
        replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
        0
    );
    pages::check(&t).unwrap();
    Ok(t)
}

fn saved(t: &Tape, node: NodeId, when: u64, record: Value) -> u64 {
    t.rows
        .iter()
        .find(|r| {
            r.when == when
                && r.what == "result"
                && r.why == "save"
                && r.fields["node"] == node.0
                && r.fields["outcome"] == "fulfilled"
                && r.fields["record"] == record
        })
        .unwrap()
        .seq
}

fn dispatch(t: &Tape, from: NodeId, to: NodeId, message: &Value) -> usize {
    t.rows
        .iter()
        .position(|r| {
            r.what == "dispatch"
                && r.why == "message"
                && r.fields["from"] == from.0
                && r.fields["to"] == to.0
                && &r.fields["message"] == message
        })
        .unwrap()
}

fn film(protocol: &str, held: bool) -> Result<Tape> {
    let desk = TWO;
    let mut h = scenarios::header(&format!("come-back-{protocol}-held"))?;
    let bob = NodeId(5);
    let both = scenarios::header(&format!("two-notebooks-{protocol}-ada-first"))?;
    h.nodes
        .push(both.nodes.into_iter().find(|n| n.node == bob).unwrap());
    h.scenario = format!("absence-{protocol}-{held}");
    for n in &mut h.nodes {
        if n.node.0 < 3 {
            n.config["other_customers"] = json!([bob]);
        }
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
    s.spawn_all()?;
    s.run(26)?;
    s.client_message(ADA, order(1))?;
    s.run(38)?;
    for peer in [ZERO, ONE] {
        s.partition(peer, TWO, 17)?;
        s.partition(TWO, peer, 17)?;
    }
    // Let the other job go first. Leaving the road idle would
    // change the input serials Two sees when the office calls.
    s.partition(if held { ADA } else { bob }, ZERO, 25)?;
    s.client_message(
        bob,
        json!({"name":{"customer":"Bob","order":1},"work":"regular"}),
    )?;
    s.client_message(ADA, order(2))?;
    s.run(46)?;
    s.client_message(ADA, lookup(1))?;
    s.client_message(ADA, lookup(2))?;
    s.run(54)?;
    let waiting = if held { ADA } else { bob };
    assert!(s.pending().iter().any(|e| e.from == waiting
        && e.to == ZERO
        && e.payload["submit"]["name"]["order"] == if held { 2 } else { 1 }));
    s.run(60)?;
    s.client_message(ADA, lookup(2))?;
    s.run(70)?;
    let t = finish(s)?;
    let ticket = |number, n| json!({"number":number,"order":order(n)});
    saved(
        &t,
        ADA,
        50,
        json!({"duplicate":{"attempt":9,"ticket":ticket(1,1)}}),
    );
    saved(
        &t,
        ADA,
        50,
        json!({"unknown":{"attempt":10,"unknown":name(2)}}),
    );
    if held {
        saved(
            &t,
            bob,
            42,
            json!({"accepted":{"attempt":7,"ticket":{"number":2,"order":{"name":{"customer":"Bob","order":1},"work":"regular"}}}}),
        );
        saved(
            &t,
            ADA,
            64,
            json!({"unknown":{"attempt":11,"unknown":name(2)}}),
        );
        saved(
            &t,
            ADA,
            66,
            json!({"accepted":{"attempt":8,"ticket":ticket(3,2)}}),
        );
    } else {
        saved(
            &t,
            ADA,
            42,
            json!({"accepted":{"attempt":8,"ticket":ticket(2,2)}}),
        );
        saved(
            &t,
            ADA,
            64,
            json!({"duplicate":{"attempt":11,"ticket":ticket(2,2)}}),
        );
    }
    let k = t.rows.partition_point(|r| r.when <= 38);
    let opening = Tape::read(&tape::encode(&t.rows[..k]))?;
    let books = pages::entries(&opening).unwrap();
    assert_eq!(books[&ZERO], books[&ONE]);
    assert_eq!(books[&ZERO], books[&TWO]);
    let first = if protocol == "raft" {
        json!(["cmd", order(1)])
    } else {
        order(1)
    };
    assert_eq!(books[&TWO].last(), Some(&first));
    Ok(t)
}
#[test]
fn can_two_say_no() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let a = film(protocol, true)?;
        let b = film(protocol, false)?;
        let view = |t: &Tape| {
            t.projection
                .timed_inputs
                .values()
                .filter(|i| i.to == TWO && i.observed_at.0 <= 54)
                .cloned()
                .collect::<Vec<_>>()
        };
        let x = view(&a);
        let y = view(&b);
        assert_eq!(x, y);
    }
    Ok(())
}

// Give each survivor an office. Ask both after the ticket arrives.
#[test]
fn a_majority_of_books_can_be_behind() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let mut h = scenarios::header(&format!("come-back-{protocol}-held"))?;
        h.scenario = format!("two-offices-{protocol}");
        let mut other = h.nodes.iter().find(|n| n.node == VIA).unwrap().clone();
        other.node = NodeId(5);
        other.config["desk"] = json!(TWO);
        for n in &mut h.nodes {
            match n.node {
                ZERO => {
                    n.config.as_object_mut().unwrap().remove("office");
                }
                ONE => n.config["office"] = json!(VIA),
                TWO => n.config["office"] = json!(other.node),
                VIA => n.config["desk"] = json!(ONE),
                _ => (),
            }
        }
        h.nodes.push(other);
        let mut s = Simulator::timed(h, Box::new(std::io::sink()), scenarios::timed_factory)?;
        s.spawn_all()?;
        s.run(26)?;
        s.client_message(ADA, order(1))?;
        s.run(28)?;
        let deciding = quorum::InputId(s.next_input_id().0 + u64::from(protocol == "paxos"));
        // Commit, publish, send Ada her ticket. Stop before the
        // Chosens (Paxos) or a later heartbeat (Raft) can teach.
        s.arm_crash(ZERO, deciding, 3)?;
        s.run(30)?;
        for via in [VIA, NodeId(5)] {
            s.client_message(ADA, json!({"lookup":name(1),"lookup_via":via}))?;
        }
        s.run(35)?;
        s.run(100)?;
        for via in [VIA, NodeId(5)] {
            s.client_message(ADA, json!({"lookup":name(1),"lookup_via":via}))?;
        }
        s.run(105)?;
        let t = finish(s)?;
        let end = t.rows.partition_point(|r| r.when <= 35);
        let books = pages::entries(&Tape::read(&tape::encode(&t.rows[..end]))?).unwrap();
        let ticket = json!({"number":1,"order":order(1)});
        let (opening, vote) = if protocol == "paxos" {
            (
                vec![],
                json!({"record":"accepted","ballot":[1,0],"slot":0,"value":order(1)}),
            )
        } else {
            (
                vec![json!(["noop"])],
                json!({"record":"tagged_log_append","term":1,"entry":["cmd",order(1)]}),
            )
        };
        let mut leader = opening.clone();
        leader.push(if protocol == "raft" {
            json!(["cmd", order(1)])
        } else {
            order(1)
        });
        assert_eq!(books[&ZERO], leader);
        let receipt = saved(
            &t,
            ADA,
            30,
            json!({"accepted":{"attempt":7,"ticket":ticket}}),
        );
        assert!(
            t.rows
                .iter()
                .any(|r| r.when == 29 && r.what == "crash" && r.fields["node"] == ZERO.0)
        );
        let later = pages::entries(&t).unwrap();
        for (desk, via, attempt) in [(ONE, VIA, 8), (TWO, NodeId(5), 9)] {
            assert_eq!(books[&desk], opening);
            assert!(saved(&t, desk, 28, json!({"protocol":vote})) < receipt);
            let checking = saved(
                &t,
                ADA,
                30,
                json!({"checking":{"attempt":attempt,"lookup":name(1),"via":via}}),
            );
            assert!(receipt < checking);
            assert!(t.rows.iter().any(|r| r.what == "dispatch"
                && r.why == "message"
                && r.when == 32
                && r.fields["to"] == desk.0
                && r.fields["from"] == via.0
                && r.fields["message"] == json!({"attempt":attempt,"lookup":name(1),"via":via})));
            saved(
                &t,
                ADA,
                34,
                json!({"unknown":{"attempt":attempt,"unknown":name(1)}}),
            );
            assert!(later[&desk].starts_with(&books[&ZERO]));
            saved(
                &t,
                ADA,
                104,
                json!({"duplicate":{"attempt":attempt+2,"ticket":ticket}}),
            );
        }
    }
    Ok(())
}

// Even an observer with all three desks’ disks at the
// instant of lookup couldn't promise Ada that no ticket will issue.
#[test]
fn a_letter_can_overtake_a_true_answer() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let mut notebook = None;
        for release in [36, 48] {
            let t = overtake(protocol, release, None)?;
            let unknown = json!({"attempt":8,"unknown":name(1)});
            let ticket = json!({"number":1,"order":order(1)});
            let office = dispatch(&t, ZERO, VIA, &unknown);
            // The lookup reaches Zero, but no desk has written
            // anything since before Ada sent the job.
            let start = t.rows.partition_point(|r| r.when < 26);
            let before = Tape::read(&tape::encode(&t.rows[..start]))?;
            let now = Tape::read(&tape::encode(&t.rows[..office]))?;
            for desk in [ZERO, ONE, TWO] {
                assert_eq!(
                    before.projection.persistent[&desk],
                    now.projection.persistent[&desk]
                );
            }
            let counter = dispatch(&t, VIA, ADA, &unknown);
            assert_eq!(t.rows[office].when, 33);
            assert_eq!(t.rows[counter].when, 44);
            let notes = notebook_entries(&t);
            assert_eq!(
                notes[2..],
                [
                    (44, json!({"unknown":unknown})),
                    (55, json!({"accepted":{"attempt":7,"ticket":ticket}})),
                ]
            );
            if let Some(other) = notebook {
                assert_eq!(notes, other);
            }
            notebook = Some(notes);
            // Before either submission arrives, no desk has the
            // order. At 44 all three have published it, or none has.
            for k in [office, counter] {
                let tick = t.rows[k].when;
                let prefix = Tape::read(&tape::encode(&t.rows[..k]))?;
                let books = pages::entries(&prefix).unwrap();
                let mut expected = vec![];
                if protocol == "raft" {
                    expected.push(json!(["noop"]));
                }
                if release < tick {
                    expected.push(if protocol == "raft" {
                        json!(["cmd", order(1)])
                    } else {
                        order(1)
                    });
                }
                for desk in [ZERO, ONE, TWO] {
                    assert_eq!(books[&desk], expected);
                }
            }
        }
    }
    Ok(())
}

fn overtake(protocol: &str, release: u64, prompt: Option<Value>) -> Result<Tape> {
    let mut h = scenarios::header(&format!("come-back-{protocol}-held"))?;
    h.scenario = format!("overtake-{protocol}-{release}");
    let mut s = Simulator::timed(h, Box::new(std::io::sink()), scenarios::timed_factory)?;
    s.spawn_all()?;
    s.run(26)?;
    s.partition(ADA, ZERO, release - 26)?;
    s.client_message(ADA, order(1))?;
    s.run(30)?;
    s.client_message(ADA, json!({"lookup":name(1),"lookup_via":VIA}))?;
    s.run(33)?;
    s.partition(VIA, ADA, 11)?;
    // Same two delivery times to Ada. Move only the
    // original submission across the answer to her lookup.
    s.partition(ZERO, ADA, 22)?;
    s.run(44)?;
    if let Some(prompt) = prompt {
        s.client_message(ADA, prompt)?;
    }
    s.run(60)?;
    let t = finish(s)?;
    let submit = json!({"attempt":7,"submit":order(1)});
    let first = dispatch(&t, ADA, ZERO, &submit);
    assert_eq!(t.rows[first].when, release);

    Ok(t)
}

fn notebook_entries(t: &Tape) -> Vec<(u64, Value)> {
    t.rows
        .iter()
        .filter(|r| {
            r.what == "result"
                && r.why == "save"
                && r.fields["node"] == ADA.0
                && r.fields["outcome"] == "fulfilled"
        })
        .map(|r| (r.when, r.fields["record"].clone()))
        .collect::<Vec<_>>()
}

// The service sees names, not wants. A repeat can buy another
// position in the log without buying another place in line.
#[test]
fn one_want() -> Result<()> {
    let opening = [
        (26, json!({"asked":{"attempt":7,"submit":order(1)}})),
        (
            30,
            json!({"checking":{"attempt":8,"lookup":name(1),"via":VIA}}),
        ),
        (44, json!({"unknown":{"attempt":8,"unknown":name(1)}})),
    ];
    for n in [1, 2] {
        for protocol in ["paxos", "raft"] {
            for release in [36, 48] {
                let prompt = if n == 1 {
                    json!({"retry":order(1),"at":ZERO})
                } else {
                    order(2)
                };
                let t = overtake(protocol, release, Some(prompt))?;
                let next = dispatch(&t, ADA, ZERO, &json!({"attempt":9,"submit":order(n)}));
                assert_eq!(t.rows[next].when, release.max(45));
                let notes = notebook_entries(&t);

                assert_eq!(notes[..3], opening);
                let request = json!({"attempt":9,"submit":order(n)});
                let action = if n == 1 {
                    json!({"retrying":{"at":ZERO,"request":request}})
                } else {
                    json!({"asked":request})
                };
                assert_eq!(notes[3], (44, action));
                let first = json!({"number":1,"order":order(1)});
                let second = if n == 1 {
                    json!({"duplicate":{"attempt":9,"ticket":first}})
                } else {
                    json!({"accepted":{"attempt":9,"ticket":{"number":2,"order":order(2)}}})
                };
                assert_eq!(
                    notes[4..],
                    [
                        (55, json!({"accepted":{"attempt":7,"ticket":first}})),
                        (55, second)
                    ]
                );
                let books = pages::entries(&t).unwrap();
                if n == 1 && release == 48 {
                    // Both waiters are satisfied by the first page.
                    let slot = u64::from(protocol == "raft");
                    let page = |slot| {
                        saved(
                            &t,
                            ZERO,
                            50,
                            json!({"published":{"slot":slot,"ticket":first}}),
                        )
                    };
                    let before = page(slot);
                    let after = page(slot + 1);
                    for attempt in [7, 9] {
                        assert!(t.rows.iter().any(|r| before < r.seq
                            && r.seq < after
                            && r.what == "result"
                            && r.why == "send"
                            && r.fields["outcome"] == "fulfilled"
                            && r.fields["node"] == ZERO.0
                            && r.fields["to"] == ADA.0
                            && r.fields["message"] == json!({"attempt":attempt,"ticket":first})));
                    }
                }
                let mut jobs = vec![order(1)];
                if n == 2 || release == 48 {
                    jobs.push(order(n));
                }
                let mut expected = jobs.clone();
                if protocol == "raft" {
                    expected = vec![json!(["noop"])];
                    expected.extend(jobs.iter().map(|job| json!(["cmd", job])));
                }
                for desk in [ZERO, ONE, TWO] {
                    assert_eq!(books[&desk], expected);
                }
                println!(
                    "{protocol}: A1 arrived at {release}. Ada sent A{n} at 44. Job pages: {}. Tickets: {n}.",
                    jobs.len()
                );
            }
        }
    }
    Ok(())
}
