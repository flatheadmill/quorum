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
    s.finalize("horizon")?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(
        replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
        0
    );
    pages::check(&t).unwrap();
    let at = |tick, node: NodeId, record: Value| {
        t.rows.iter().any(|r| {
            r.when == tick
                && r.what == "result"
                && r.why == "save"
                && r.fields["node"] == node.0
                && r.fields["record"] == record
        })
    };
    let ticket = |number, n| json!({"number":number,"order":order(n)});
    assert!(at(
        50,
        ADA,
        json!({"duplicate":{"attempt":9,"ticket":ticket(1,1)}})
    ));
    assert!(at(
        50,
        ADA,
        json!({"unknown":{"attempt":10,"unknown":name(2)}})
    ));
    if held {
        assert!(at(
            42,
            bob,
            json!({"accepted":{"attempt":7,"ticket":{"number":2,"order":{"name":{"customer":"Bob","order":1},"work":"regular"}}}})
        ));
        assert!(at(
            64,
            ADA,
            json!({"unknown":{"attempt":11,"unknown":name(2)}})
        ));
        assert!(at(
            66,
            ADA,
            json!({"accepted":{"attempt":8,"ticket":ticket(3,2)}})
        ));
    } else {
        assert!(at(
            42,
            ADA,
            json!({"accepted":{"attempt":8,"ticket":ticket(2,2)}})
        ));
        assert!(at(
            64,
            ADA,
            json!({"duplicate":{"attempt":11,"ticket":ticket(2,2)}})
        ));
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
