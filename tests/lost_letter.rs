//! Same sender, same issued ticket, same silence at a restarted customer.
//! Can the old answer still arrive?
#[path = "support/pages.rs"]
mod pages;
use quorum::{
    NodeId, Result, Simulator,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape,
};
use serde_json::json;
const ZERO: NodeId = NodeId(0);
const ONE: NodeId = NodeId(1);
const TWO: NodeId = NodeId(2);
const ADA: NodeId = NodeId(3);

fn film(protocol: &str, hold: bool) -> Result<Tape> {
    let mut h = scenarios::header(&format!("another-desk-{protocol}-retry"))?;
    h.scenario = format!("lost-letter-{protocol}-{hold}");
    let mut s = Simulator::timed(h, Box::new(std::io::sink()), scenarios::timed_factory)?;
    s.spawn_all()?;
    s.run(26)?;
    let name = json!({"customer":"Ada","order":1});
    s.partition(TWO, ZERO, 8)?;
    s.client_message(ADA, json!({"name":name,"work":"regular"}))?;
    s.run(29)?;
    s.crash(ADA)?;
    s.crash(ZERO)?;
    if hold {
        s.partition(ZERO, ADA, 61)?;
    }
    s.run(31)?;
    s.recover(ADA)?;
    s.recover(ZERO)?;
    s.run(56)?;
    s.client_message(ADA, json!({"retry":name,"at":ONE}))?;
    s.run(100)?;
    s.finalize("horizon")?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(
        replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
        0
    );
    assert_eq!(pages::check(&t), Ok(()));
    Ok(t)
}

#[test]
fn lost_or_merely_late() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let lost = film(protocol, false)?;
        let late = film(protocol, true)?;
        let send = |t: &Tape| {
            t.rows
                .iter()
                .find(|r| {
                    r.what == "result"
                        && r.why == "send"
                        && r.fields["node"] == ZERO.0
                        && r.fields["to"] == ADA.0
                })
                .unwrap()
                .clone()
        };
        let old = send(&lost);
        assert_eq!(old, send(&late));
        assert_eq!(old.when, 29);
        assert_eq!(old.fields["message"]["attempt"], 7);
        let id = &old.fields["message_id"];
        let disposition = |t: &Tape| {
            t.rows
                .iter()
                .filter(|r| {
                    matches!(r.what.as_str(), "drop" | "dispatch")
                        && r.why == "message"
                        && r.fields["message_id"] == *id
                })
                .cloned()
                .collect::<Vec<_>>()
        };
        let dropped = disposition(&lost);
        let delivered = disposition(&late);
        assert_eq!(dropped.len(), 1);
        assert_eq!(delivered.len(), 1);
        let d = &dropped[0];
        let r = &delivered[0];
        assert_eq!((d.when, d.what.as_str()), (30, "drop"));
        assert_eq!(d.fields["reason"], "crashed_recipient");
        assert_eq!((r.when, r.what.as_str()), (90, "dispatch"));
        assert_eq!(r.fields["from_incarnation"], 0);
        assert_eq!(r.fields["to_incarnation"], 1);
        assert_eq!(r.fields["message"], old.fields["message"]);

        // Compare the reconstructed notebooks and even their inputs
        // through the last quiet tick. Only the world can see the queue.
        let before = |t: &Tape| {
            quorum::projection::Projection::from_rows(
                &t.rows[..t.rows.partition_point(|r| r.when < 90)],
            )
        };
        let a = before(&lost)?;
        let b = before(&late)?;
        assert_eq!(a.persistent, b.persistent);
        let heard = |p: &quorum::projection::Projection| {
            p.timed_inputs
                .values()
                .filter(|i| i.to == ADA)
                .cloned()
                .collect::<Vec<_>>()
        };
        assert_eq!(heard(&a), heard(&b));
        let pending = |p: &quorum::projection::Projection| {
            p.pending
                .iter()
                .any(|e| e.to == ADA && e.from == ZERO && e.send_tick == 29)
        };
        assert!(!pending(&a));
        assert!(pending(&b));
        let pad = &a.persistent[&ADA];
        assert_eq!(pad.len(), 3);
        assert_eq!(pad[2]["accepted"]["attempt"], 8);
        assert_eq!(
            pad[2]["accepted"]["ticket"],
            old.fields["message"]["ticket"]
        );
        assert_eq!(lost.projection.persistent[&ADA], *pad);
        assert_eq!(
            late.projection.persistent[&ADA][3],
            json!({"duplicate":old.fields["message"]})
        );
        println!(
            "{protocol}: send {}, drop {} or delivery {}, same notebooks through 89",
            old.seq + 1,
            d.seq + 1,
            r.seq + 1
        );
    }
    Ok(())
}
