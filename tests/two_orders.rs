//! Two unfinished orders or just two live attempts? Ask Ada, not the desks.
use quorum::{
    NodeId, Result,
    projection::{Projection, Tape},
    replay::{self, Mode},
    scenarios,
    tape::{self, Event},
};
use serde_json::json;
use std::io;

const ZERO: NodeId = NodeId(0);
const ADA: NodeId = NodeId(3);

fn film(protocol: &str, overlap: bool) -> Result<Tape> {
    let ending = if overlap { "overlap" } else { "serial" };
    let name = format!("two-orders-{protocol}-{ending}");
    let s = scenarios::capture(&name, Box::new(io::sink()))?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    let report = replay::timed(&t, Mode::Strict, scenarios::timed_factory)?;
    assert_eq!(report.uncertified_answers, 0);
    assert!(t.projection.finalized);

    let a1 = json!({"name":{"customer":"Ada","order":1},"work":"regular"});
    let a2 = json!({"name":{"customer":"Ada","order":2},"work":"regular"});
    let (second, lookup) = if overlap { (8, 9) } else { (9, 8) };
    let send = json!({"attempt":second,"submit":a2});
    let ask = json!({"asked":send});
    let check = json!({"checking":{"attempt":lookup,"lookup":a1["name"],"via":4}});
    let ticket = json!({"order":a1,"number":1});
    let accept = json!({"accepted":{"attempt":lookup,"ticket":ticket}});
    let mut expected = vec![json!({"asked":{"attempt":7,"submit":a1}})];
    if overlap {
        expected.extend([ask, check, accept]);
    } else {
        expected.extend([check, accept, ask]);
    }

    // The late letter has been handled but A2 hasn't even reached Zero.
    let end = t.rows.partition_point(|r| r.when <= 90);
    let then = Projection::from_rows(&t.rows[..end])?;
    expected.push(json!({"duplicate":{"attempt":7,"ticket":ticket}}));
    assert_eq!(then.persistent[&ADA], expected);
    let on_road: Vec<_> = then.pending.iter().filter(|e| e.from == ADA).collect();
    assert_eq!(on_road.len(), 1);
    assert_eq!(on_road[0].to, ZERO);
    assert_eq!(on_road[0].send_tick, if overlap { 31 } else { 35 });
    assert_eq!(on_road[0].payload, send);
    assert_eq!(then.partitions[&(ADA, ZERO)], 94);

    let arrivals: Vec<_> = t
        .rows
        .iter()
        .filter(|r| r.what == "dispatch" && r.why == "message" && r.fields["to"] == ADA.0)
        .map(|r| {
            (
                r.when,
                r.fields["from"].as_i64().unwrap(),
                r.fields["message"]["attempt"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(arrivals, [(35, 4, lookup), (90, 0, 7), (97, 0, second)]);
    let next = json!({"order":a2,"number":2});
    expected.push(json!({"accepted":{"attempt":second,"ticket":next}}));
    assert_eq!(t.projection.persistent[&ADA], expected);

    // The number alone can't show that relearning A1 didn't publish it
    // twice. Inspect the actual pages, including both Raft no-ops.
    let pages: Vec<_> = t.projection.persistent[&ZERO]
        .iter()
        .filter_map(|record| record.get("published"))
        .collect();
    let book = if protocol == "raft" {
        json!([{"slot":0,"ticket":null}, {"slot":1,"ticket":ticket},
               {"slot":2,"ticket":null}, {"slot":3,"ticket":next}])
    } else {
        json!([{"slot":0,"ticket":ticket},{"slot":1,"ticket":next}])
    };
    assert_eq!(json!(pages), book);
    // Only the question already on the road, never a retry or new customer.
    assert!(!t.rows.iter().any(|r| r.when > 35 && r.what == "external"));
    Ok(t)
}

fn desk_results(t: &Tape) -> Vec<&Event> {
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
fn two_unfinished_orders() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let overlap = film(protocol, true)?;
        let serial = film(protocol, false)?;
        // All desk effects other than sends to the customer or office.
        assert_eq!(desk_results(&overlap), desk_results(&serial));
        // Even the duplicate decision sits in an identical stretch of
        // global tape. The parked envelopes, of course, differ.
        let start = overlap.rows.partition_point(|r| r.when <= 35);
        let end = overlap.rows.partition_point(|r| r.when < 94) + 1; // Include advance to 94.
        assert_eq!(
            tape::encode(&overlap.rows[start..end]),
            tape::encode(&serial.rows[start..end])
        );
        for (t, attempt) in [(&overlap, 8), (&serial, 9)] {
            let arrival = &t.rows[end];
            assert_eq!(arrival.what, "arrive");
            assert_eq!(arrival.when, 94);
            assert_eq!(arrival.fields["from"], ADA.0);
            assert_eq!(arrival.fields["message"]["attempt"], attempt);
        }
    }
    Ok(())
}
