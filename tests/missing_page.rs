//! Two has voted for both orders, but has only heard the second decision.
//! Can it number the second order? Who fills the hole?
use quorum::{
    NodeId, Result, Simulator,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape,
};
use serde_json::json;

const ZERO: NodeId = NodeId(0);
const TWO: NodeId = NodeId(2);
const ADA: NodeId = NodeId(3);
const VIA: NodeId = NodeId(4);

#[derive(Clone, Copy, Debug)]
enum Restart {
    Neither,
    Learner,
    Leader,
    Both,
}

fn run(restart: Restart) -> Result<Tape> {
    let mut h = scenarios::header("come-back-paxos-held")?;
    h.scenario = format!("missing-page-{restart:?}");
    // Route both lookups through the office to Two, not Zero.
    for n in &mut h.nodes {
        match n.node {
            ZERO => {
                n.config.as_object_mut().unwrap().remove("office");
            }
            TWO => n.config["office"] = json!(VIA),
            VIA => n.config["desk"] = json!(TWO),
            _ => (),
        }
    }
    let mut s = Simulator::timed(h, Box::new(std::io::sink()), scenarios::timed_factory)?;
    s.spawn_all()?;
    s.run(26)?;
    let ask = |n| json!({"name":{"customer":"Ada","order":n},"work":"regular"});
    let lookup = json!({"lookup":{"customer":"Ada","order":2},"lookup_via":VIA});
    s.client_message(ADA, ask(1))?;
    s.run(29)?;
    s.crash(TWO)?;
    s.run(30)?;
    s.recover(TWO)?;
    s.client_message(ADA, ask(2))?;
    s.run(36)?;
    s.client_message(ADA, &lookup)?;
    s.run(40)?;
    if matches!(restart, Restart::Learner | Restart::Both) {
        s.crash(TWO)?;
        s.recover(TWO)?;
    }
    if !matches!(restart, Restart::Neither | Restart::Learner) {
        s.crash(ZERO)?;
        s.recover(ZERO)?;
    }
    s.run(90)?;
    s.client_message(ADA, &lookup)?;
    s.run(95)?;
    s.finalize("horizon")?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(
        replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
        0
    );
    Ok(t)
}

#[test]
fn missing_page() -> Result<()> {
    for restart in [
        Restart::Neither,
        Restart::Learner,
        Restart::Leader,
        Restart::Both,
    ] {
        let t = run(restart)?;
        assert!(t.rows.iter().any(|r| r.what == "drop"
            && r.fields["to"] == TWO.0
            && r.fields["reason"] == "crashed_recipient"
            && r.fields["message"]["type"] == "chosen"
            && r.fields["message"]["slot"] == 0));
        let mut votes = vec![];
        let mut claims = vec![];
        let mut pages = vec![];
        for r in &t.rows {
            if r.what != "result" || r.fields["node"] != TWO.0 {
                continue;
            }
            if r.when < 34 && r.why == "save" {
                let vote = &r.fields["record"]["protocol"];
                if vote["record"] == "accepted" {
                    votes.push((
                        vote["slot"].as_u64().unwrap(),
                        vote["value"]["name"]["order"].as_u64().unwrap(),
                    ));
                }
            }
            if r.why == "commit" {
                claims.push((
                    r.when,
                    r.get::<u64>("slot")?,
                    r.get::<u64>("parent_input_id")?,
                ));
            }
            if let Some(page) = r.fields.get("record").and_then(|v| v.get("published")) {
                let n = pages.len() + 1;
                assert_eq!(page["slot"], n - 1);
                assert_eq!(page["ticket"]["number"], n);
                assert_eq!(page["ticket"]["order"]["name"]["order"], n);
                pages.push((r.when, r.get::<u64>("parent_input_id")?));
            }
        }
        assert_eq!(votes, [(0, 1), (1, 2)]);
        let notes = &t.projection.persistent[&ADA];
        assert_eq!(notes[3]["accepted"]["ticket"]["number"], 2);
        assert_eq!(notes[5]["unknown"]["attempt"], 9);
        assert_eq!(claims[0].0, 34);
        assert_eq!(claims[0].1, 1);
        println!("{restart:?}: claims (tick,slot,input) {claims:?}; pages (tick,input) {pages:?}");
        if matches!(restart, Restart::Neither | Restart::Learner) {
            assert_eq!(claims.len(), 1);
            assert!(pages.is_empty());
            assert_eq!(notes[7]["unknown"]["attempt"], 10);
            continue;
        }
        assert_eq!(
            notes[7]["duplicate"]["ticket"],
            notes[3]["accepted"]["ticket"]
        );
        assert_eq!(claims[1].1, 0);
        let fill = claims[1].2;
        // Same publication tick, different cause. A surviving desk
        // drains both pages on learning slot zero. A rebuilt one
        // has to hear slot one again, even though it voted for it.
        let second = match restart {
            Restart::Leader => {
                assert_eq!(claims.len(), 2);
                fill
            }
            Restart::Both => {
                assert_eq!(claims.len(), 3);
                assert_eq!(claims[2].1, 1);
                assert_ne!(fill, claims[2].2);
                claims[2].2
            }
            Restart::Neither | Restart::Learner => unreachable!(),
        };
        assert_eq!(pages, [(54, fill), (54, second)]);
    }
    Ok(())
}
