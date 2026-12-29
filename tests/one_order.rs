//! The middle film has the same silence at Ada as the crash and the
//! same history at Zero as the successful delivery.
use quorum::{
    NodeId, Result,
    projection::Tape,
    replay::{self, Mode},
    scenarios,
    tape::{self, Event},
};
use serde_json::json;
use std::io;

const ZERO: NodeId = NodeId(0);
const ADA: NodeId = NodeId(3);

fn film(protocol: &str, ending: &str) -> Result<Tape> {
    let name = format!("one-order-{protocol}-{ending}");
    let s = scenarios::capture(&name, Box::new(io::sink()))?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    let report = replay::timed(&t, Mode::Strict, scenarios::timed_factory)?;
    assert_eq!(report.uncertified_answers, 0);
    assert!(t.projection.finalized);
    assert_eq!(t.projection.tick, 30);
    let header = t.projection.header.as_ref().unwrap();
    assert!(!header.acceptors.contains(&ADA));
    Ok(t)
}

// Keep even seq. A message sent towards Ada isn't an observation at Ada.
fn lane(t: &Tape, who: NodeId) -> Vec<&Event> {
    t.rows
        .iter()
        .filter(|r| match r.what.as_str() {
            "arrive" | "dispatch" => r.fields["to"] == who.0,
            "spawn" | "pause" | "crash" | "desire" | "close" | "attempt" | "result" => {
                r.fields["node"] == who.0
            }
            _ => false,
        })
        .collect()
}

fn last_turn(t: &Tape) -> Vec<&Event> {
    let zero = lane(t, ZERO);
    let start = zero.iter().rposition(|r| r.what == "dispatch").unwrap();
    zero[start..]
        .iter()
        .copied()
        .filter(|r| r.what == "result")
        .collect()
}

#[test]
fn one_order_three_endings() -> Result<()> {
    let order = json!({"name":{"customer":"Ada","order":1},"work":"regular"});
    let ask = json!({"attempt":7,"submit":order});
    let ticket = json!({"order":order,"number":1});
    let reply = json!({"attempt":7,"ticket":ticket});
    for protocol in ["paxos", "raft"] {
        let crash = film(protocol, "claim")?;
        let held = film(protocol, "held")?;
        let heard = film(protocol, "delivered")?;
        assert_eq!(lane(&crash, ADA), lane(&held, ADA));
        assert_eq!(lane(&held, ZERO), lane(&heard, ZERO));

        // Stop on the command claim. Even the next Save was abandoned.
        let slot = usize::from(protocol == "raft");
        let cut = last_turn(&crash);
        assert_eq!(cut.len(), 1);
        let claim = cut[0];
        assert_eq!(claim.why, "commit");
        assert_eq!(claim.fields["slot"], slot);
        assert_eq!(
            claim.fields["entry"],
            if slot == 1 {
                json!(["cmd", order])
            } else {
                order.clone()
            }
        );
        assert_eq!(claim.fields["outcome"], "fulfilled");
        assert_eq!(crash.rows[claim.seq as usize + 1].what, "crash");
        let pages: Vec<_> = crash.projection.persistent[&ZERO]
            .iter()
            .filter_map(|v| v.get("published"))
            .collect();
        assert_eq!(pages.len(), slot);
        if slot == 1 {
            assert_eq!(pages[0], &json!({"slot":0,"ticket":null}));
        }

        // This is also Zero's last turn in the delivered film.
        let turn = last_turn(&held);
        assert_eq!(turn[0].why, "commit");
        assert_eq!(turn[0].fields["entry"], claim.fields["entry"]);
        assert_eq!(turn[1].why, "save");
        assert_eq!(
            turn[1].fields["record"],
            json!({"published":{"slot":slot,"ticket":ticket}})
        );
        assert_eq!(turn[2].why, "send");
        assert_eq!(turn[2].fields["to"], ADA.0);
        assert_eq!(turn[2].fields["message"], reply);
        let letter = held
            .projection
            .pending
            .iter()
            .find(|e| e.to == ADA)
            .unwrap();
        assert_eq!(letter.from, ZERO);
        assert_eq!(letter.payload, reply);
        assert!(letter.deliver_tick <= held.projection.tick);

        for (t, accepted) in [(&held, false), (&heard, true)] {
            let mut inputs = vec!["start", "client"];
            let mut notebook = vec![json!({"asked":ask})];
            if accepted {
                inputs.push("message");
                notebook.push(json!({"accepted":reply}));
            }
            let dispatches: Vec<_> = lane(t, ADA)
                .into_iter()
                .filter(|r| r.what == "dispatch")
                .map(|r| r.why.as_str())
                .collect();
            assert_eq!(dispatches, inputs);
            assert_eq!(t.projection.persistent[&ADA], notebook);
        }
    }
    Ok(())
}
