//! Two has voted for both orders, but has only heard the second decision.
//! Can it number the second order? Who fills the hole?
#[path = "support/pages.rs"]
pub mod pages;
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

fn opening(restart: Restart) -> Result<Simulator> {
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
    Ok(s)
}

fn finish(mut s: Simulator, when: u64) -> Result<Tape> {
    let lookup = json!({"lookup":{"customer":"Ada","order":2},"lookup_via":VIA});
    s.run(when)?;
    s.client_message(ADA, &lookup)?;
    s.run(when + 5)?;
    s.finalize("horizon")?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(
        replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
        0
    );
    pages::check(&t).unwrap();
    quorum::timed_paxos_account::desks(&t)?;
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
        let t = finish(opening(restart)?, 90)?;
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
        assert_eq!(notes[5]["duplicate"]["attempt"], 9);
        assert_eq!(claims[0].0, 34);
        assert_eq!(claims[0].1, 1);
        println!("{restart:?}: claims (tick,slot,input) {claims:?}; pages (tick,input) {pages:?}");
        assert_eq!(
            notes[5]["duplicate"]["ticket"],
            notes[3]["accepted"]["ticket"]
        );
        assert_eq!(
            notes[7]["duplicate"]["ticket"],
            notes[3]["accepted"]["ticket"]
        );
        // Both letters arrive at 34. The ordinary broadcast supplies
        // slot one first, but the repair of slot zero releases both pages.
        let fill = claims[1].2;
        assert_eq!(claims[1], (34, 0, fill));
        assert!(claims[0].2 < fill);
        assert_eq!(pages, [(34, fill), (34, fill)]);
        let questions: Vec<_> = t
            .rows
            .iter()
            .filter(|r| {
                r.what == "result"
                    && r.why == "send"
                    && r.fields["node"] == TWO.0
                    && r.fields["message"]["type"] == "ask"
            })
            .map(|r| (r.when, r.fields["message"]["slot"].clone()))
            .collect();
        assert_eq!(questions, [(32, json!(0))]);
    }
    Ok(())
}

// Take One away. Zero needs Two on every subsequent order.
#[test]
fn the_indispensable_voter() -> Result<()> {
    let mut s = opening(Restart::Neither)?;
    s.crash(NodeId(1))?;
    for n in 3..=32 {
        s.client_message(
            ADA,
            json!({"name":{"customer":"Ada","order":n},"work":"regular"}),
        )?;
        s.run(s.tick() + 5)?;
    }
    let t = finish(s, 200)?;
    let pad = &t.projection.persistent[&ADA];
    let numbers: Vec<_> = pad
        .iter()
        .filter_map(|n| n.pointer("/accepted/ticket/number")?.as_u64())
        .collect();
    assert_eq!(numbers, (1..=32).collect::<Vec<_>>());
    let mut votes = vec![];
    let mut claims = vec![];
    for r in &t.rows {
        if r.what != "result" || r.fields["node"] != TWO.0 {
            continue;
        }
        if r.why == "commit" {
            claims.push(r.get::<u64>("slot")?);
        }
        if r.why == "save" {
            let record = &r.fields["record"];

            let vote = &record["protocol"];
            if vote["record"] == "accepted" {
                assert_eq!(vote["ballot"], json!([1, 0]));
                votes.push(vote["slot"].as_u64().unwrap());
            }
        }
    }
    assert_eq!(votes, (0..32).collect::<Vec<_>>());
    assert_eq!(claims, [1, 0].into_iter().chain(2..32).collect::<Vec<_>>());
    let books = pages::entries(&t).unwrap();
    assert_eq!(books[&TWO], books[&ZERO]);
    assert_eq!(books[&TWO].len(), 32);
    assert_eq!(pad.last().unwrap()["duplicate"]["ticket"]["number"], 2);
    Ok(())
}
