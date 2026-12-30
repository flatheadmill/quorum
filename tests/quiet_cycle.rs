//! The Quiet Desk before learner repair. See docs/quiet-desk.md.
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
const TWO: NodeId = NodeId(2);
const ADA: NodeId = NodeId(3);
const VIA: NodeId = NodeId(4);

fn film(alg: &str, short: bool, replace: bool) -> Result<Tape> {
    let mut h = scenarios::header(&format!("come-back-{alg}-held"))?;
    h.scenario = format!("quiet-{alg}-{short}-{replace}");
    // For the short Raft book, one lookup at live One spends five
    // inputs, matching the second order. Paxos queries Two after restart.
    for n in &mut h.nodes {
        match n.node {
            ZERO => {
                n.config.as_object_mut().unwrap().remove("office");
            }
            NodeId(1) if alg == "raft" => n.config["office"] = json!(VIA),
            TWO if alg != "raft" => n.config["office"] = json!(VIA),
            VIA => n.config["desk"] = json!(if alg == "raft" { NodeId(1) } else { TWO }),
            _ => (),
        }
    }
    let mut s = Simulator::timed(h, Box::new(std::io::sink()), scenarios::timed_factory)?;
    s.spawn_all()?;
    s.run(26)?;
    let ask = |n| json!({"name":{"customer":"Ada","order":n},"work":"regular"});
    s.client_message(ADA, ask(1))?;
    s.run(38)?;
    s.crash(TWO)?;
    if short && alg == "raft" {
        s.client_message(ADA, json!({"lookup":ask(1)["name"],"lookup_via":VIA}))?;
    } else if short {
        for _ in 0..3 {
            s.client_message(ADA, json!({"retry":ask(1)["name"],"at":ZERO}))?;
        }
    } else {
        s.client_message(ADA, ask(2))?;
    }
    s.run(42)?;
    assert!(s.pending().is_empty(), "{:?}", s.pending());
    s.recover(TWO)?;
    s.run(94)?;
    if !short && alg == "paxos" {
        s.client_message(ADA, json!({"lookup":ask(2)["name"],"lookup_via":VIA}))?;
        s.run(102)?;
        if replace {
            s.crash(ZERO)?;
        }
        s.run(150)?;
    }
    s.finalize("horizon")?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(
        replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
        0
    );
    assert_eq!(pages::check(&t), Ok(()));
    for n in &t.projection.header.as_ref().unwrap().nodes {
        scenarios::timed_factory(n, &t.projection.persistent[&n.node])?;
    }
    Ok(t)
}

#[test]
fn quiet_cycle() -> Result<()> {
    let replace = film("paxos", false, true)?;
    let short = film("paxos", true, false)?;
    let stable = film("paxos", false, false)?;
    let seen = |t: &Tape| {
        t.projection
            .timed_inputs
            .values()
            .filter(|i| i.to == TWO && i.observed_at.0 <= 94)
            .cloned()
            .collect::<Vec<_>>()
    };

    assert_eq!(seen(&replace), seen(&short));
    assert_eq!(seen(&replace), seen(&stable));
    assert_eq!(
        short.projection.persistent[&TWO],
        stable.projection.persistent[&TWO]
    );
    let pages = |t: &Tape, n: NodeId| {
        t.rows
            .iter()
            .filter(|r| r.what == "result" && r.why == "save" && r.fields["node"] == n.0)
            .filter_map(|r| {
                Some((
                    r.when,
                    r.fields["record"]
                        .pointer("/published/ticket/number")?
                        .as_u64()?,
                ))
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(pages(&short, ZERO), [(29, 1)]);
    assert_eq!(pages(&replace, ZERO), [(29, 1), (41, 2)]);
    assert_eq!(pages(&stable, ZERO), pages(&replace, ZERO));
    assert_eq!(pages(&short, TWO), [(30, 1)]);
    assert_eq!(pages(&stable, TWO), [(30, 1)]);
    assert_eq!(pages(&replace, TWO), [(30, 1), (125, 2)]);
    assert_eq!(
        replace.projection.persistent[&ADA],
        stable.projection.persistent[&ADA]
    );
    let decisions: Vec<_> = stable
        .rows
        .iter()
        .filter(|r| r.what == "result" && r.why == "save" && r.fields["node"] == ADA.0)
        .map(|r| r.when)
        .collect();
    assert_eq!(decisions, [26, 30, 38, 42, 94, 98]);
    let pad = &replace.projection.persistent[&ADA];
    assert_eq!(pad[3]["accepted"]["ticket"]["number"], 2);
    assert_eq!(
        pad[5]["unknown"]["unknown"],
        pad[3]["accepted"]["ticket"]["order"]["name"]
    );
    assert_eq!(
        short.projection.persistent[&ADA]
            .iter()
            .filter(|r| r.get("duplicate").is_some())
            .count(),
        3
    );
    for t in [&replace, &short, &stable] {
        let results: Vec<_> = t
            .rows
            .iter()
            .filter(|r| r.when > 42 && r.when < 94 && r.what == "result")
            .collect();
        assert_eq!(results.len(), 13 * 5);
        for (i, cycle) in results.chunks_exact(5).enumerate() {
            let when = 43 + 4 * i as u64;
            for (r, to) in cycle[..2].iter().zip([1, 2]) {
                assert_eq!((r.when, r.why.as_str()), (when, "send"));
                assert_eq!(r.fields["node"], 0);
                assert_eq!(r.fields["to"], to);
                assert_eq!(
                    r.fields["message"],
                    json!({"type":"heartbeat","ballot":[1,0]})
                );
            }
            for (r, (node, at, deadline)) in cycle[2..].iter().zip([
                (0, when, when + 4),
                (1, when + 1, when + 21),
                (2, when + 1, when + 32),
            ]) {
                assert_eq!((r.when, r.why.as_str()), (at, "schedule"));
                assert_eq!(r.fields["node"], node);
                assert_eq!(r.fields["deadline"], deadline);
            }
        }
    }
    println!(
        "{} identical inputs at Two. Ada gets two at 42; Two says Unknown. Leave Zero alone: one page at 150. Stop Zero at 102: two pages at 125.",
        seen(&replace).len()
    );
    Ok(())
}

#[test]
fn raft_teaches_on_the_first_message() -> Result<()> {
    let long_book = film("raft", false, false)?;
    let short_book = film("raft", true, false)?;
    let inputs = |t: &Tape| {
        t.projection
            .timed_inputs
            .values()
            .filter(|i| i.to == TWO && i.observed_at.0 < 45)
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(inputs(&long_book), inputs(&short_book));
    let order = json!({"name":{"customer":"Ada","order":2},"work":"regular"});
    for (t, long) in [(&long_book, true), (&short_book, false)] {
        let i = t
            .projection
            .timed_inputs
            .values()
            .find(|i| i.to == TWO && i.observed_at.0 >= 45)
            .unwrap();
        assert_eq!((i.observed_at.0, i.input_id.0), (45, 56));
        let entries = if long {
            json!([[1, ["cmd", order]]])
        } else {
            json!([])
        };
        let end = if long { 2 } else { 1 };
        assert_eq!(
            i.event,
            quorum::time::Event::Message {
                from: ZERO,
                payload: json!({"type":"append_entries","leader":0,"term":1,"prev":{"index":1,"term":1},"leader_commit":end,"entries":entries})
            }
        );
        let results: Vec<_> = t
            .rows
            .iter()
            .filter(|r| r.what == "result" && r.fields["parent_input_id"] == 56)
            .collect();
        let slots: Vec<_> = results
            .iter()
            .filter(|r| r.why == "commit")
            .map(|r| r.fields["slot"].as_u64().unwrap())
            .collect();
        assert_eq!(slots, (0..=end).collect::<Vec<_>>());
        let pages: Vec<_> = results
            .iter()
            .filter(|r| r.why == "save")
            .filter_map(|r| r.fields["record"].get("published"))
            .collect();
        assert_eq!(pages.len(), usize::from(long));
        if long {
            assert_eq!(
                pages[0],
                &json!({"slot":2,"ticket":{"number":2,"order":order}})
            );
        }
        println!(
            "Raft at 45: input 56, {} entries, {} claims, {} new pages.",
            entries.as_array().unwrap().len(),
            slots.len(),
            pages.len()
        );
    }
    Ok(())
}
