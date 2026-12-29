//! The two offers can cost one slot or two. They can issue only one ticket.
use quorum::{
    NodeId, Result,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape,
};
use serde_json::{Value, json};
use std::io;

const ADA: NodeId = NodeId(3);

fn film(protocol: &str, ending: &str) -> Result<Tape> {
    let name = format!("competing-offers-{protocol}-{ending}");
    let s = scenarios::capture(&name, Box::new(io::sink()))?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert!(t.projection.finalized);
    assert_eq!(
        replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
        0
    );
    let h = t.projection.header.as_ref().unwrap();
    for spec in &h.nodes {
        scenarios::timed_factory(spec, &t.projection.persistent[&spec.node])?;
    }
    Ok(t)
}

fn order(id: u64, work: &str) -> Value {
    json!({"name":{"customer":"Ada","order":id},"work":work})
}

fn ticket(id: u64, work: &str) -> Value {
    json!({"number":id,"order":order(id, work)})
}

fn books(t: &Tape, through: u64, desks: &[i32], expected: &[Value]) {
    for &desk in desks {
        let pages: Vec<_> = t
            .rows
            .iter()
            .take_while(|r| r.when <= through)
            .filter(|r| r.what == "result" && r.why == "save" && r.fields["node"] == desk)
            .filter_map(|r| r.fields["record"].get("published").cloned())
            .collect();
        assert_eq!(pages, expected, "desk {desk} through {through}");
    }
}

#[test]
fn the_binding_answers_both_offers() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        for ending in ["together", "apart"] {
            let t = film(protocol, ending)?;
            let raft = protocol == "raft";
            let apart = ending == "apart";
            let prompts: Vec<_> = t
                .rows
                .iter()
                .filter(|r| r.what == "external")
                .map(|r| r.when)
                .collect();
            if apart {
                assert_eq!(prompts, [25, 26, 36, 86]);
            } else {
                assert_eq!(prompts, [26, 26, 36]);
            }
            answers(&t, raft, apart)?;
            pages_on_all_desks(&t, raft, apart);
        }
    }
    Ok(())
}

fn answers(t: &Tape, raft: bool, apart: bool) -> Result<()> {
    let (regular, rush) = if apart { (8, 7) } else { (7, 8) };
    let yes = json!({"attempt":regular,"ticket":ticket(1,"regular")});
    let no = json!({"attempt":rush,"conflict":order(1,"rush")});
    let notes = &t.projection.persistent[&ADA];
    assert_eq!(notes.len(), if apart { 8 } else { 6 });
    let (accepted, refused) = if apart { (2, 3) } else { (3, 2) };
    assert_eq!(notes[accepted], json!({"accepted":yes}));
    assert_eq!(notes[refused], json!({"refused":no}));
    assert_eq!(
        notes[5],
        json!({"accepted":{"attempt":9,"ticket":ticket(2,"rush")}})
    );
    if apart {
        assert_eq!(
            notes[7],
            json!({"accepted":{"attempt":10,"ticket":ticket(3,"regular")}})
        );
    }

    // Who heard which offer first? Both arrived before anyone
    // published A1. Both replies leave on a winning page's turn.
    let mut offers = vec![];
    let mut winner = [None; 3];
    let mut replies = vec![];
    for r in &t.rows {
        let f = &r.fields;
        if r.what == "dispatch" && r.why == "message" && f["from"] == ADA.0 && r.when <= 35 {
            offers.push((r.when, r.get::<NodeId>("to")?, f["message"].clone()));
        }
        if r.what != "result" || f["outcome"] != "fulfilled" || f["node"] == ADA.0 {
            continue;
        }
        let desk: usize = r.get("node")?;
        if r.why == "save" && f["record"]["published"]["ticket"] == ticket(1, "regular") {
            winner[desk] = Some((r.seq, &f["parent_input_id"]));
        }
        if r.why == "commit"
            && (f["entry"] == order(1, "rush") || f["entry"] == json!(["cmd", order(1, "rush")]))
        {
            // Neither attempt had to wait for a losing claim.
            assert_eq!(replies.len(), 2);
        }
        if r.why == "send" && f["to"] == ADA.0 && f["message"]["attempt"].as_u64().unwrap() < 9 {
            let (page, turn) = winner[desk].expect("answer without a local binding");
            assert!(page < r.seq);
            assert_eq!(turn, &f["parent_input_id"]);
            replies.push((r.when, desk, f["message"].clone()));
        }
    }
    let a = (
        27,
        NodeId(0),
        json!({"attempt":regular,"submit":order(1,"regular")}),
    );
    let b = (
        if apart { 26 } else { 27 },
        if apart { NodeId(1) } else { NodeId(0) },
        json!({"attempt":rush,"submit":order(1,"rush")}),
    );
    if apart {
        assert_eq!(offers, [b, a]);
        assert_eq!(replies, [(29, 0, yes), (if raft { 33 } else { 30 }, 1, no)]);
    } else {
        assert_eq!(offers, [a, b]);
        assert_eq!(replies, [(29, 0, no), (29, 0, yes)]);
    }

    Ok(())
}

fn pages_on_all_desks(t: &Tape, raft: bool, apart: bool) {
    let mut pages = vec![];
    if raft {
        pages.push(json!({"slot":0,"ticket":null}));
    }
    pages.push(json!({"slot":pages.len(),"ticket":ticket(1,"regular")}));
    if !apart {
        pages.push(json!({"slot":pages.len(),"conflict":order(1,"rush")}));
    }
    // All three desks, including Two who never heard Ada.
    // Neither A2 nor A3 supplied the missing step.
    books(t, 35, &[0, 1, 2], &pages);
    pages.push(json!({"slot":pages.len(),"ticket":ticket(2,"rush")}));
    books(t, 46, &[0, 1, 2], &pages);
    if apart {
        pages.push(if raft {
            json!({"slot":3,"ticket":null})
        } else {
            json!({"slot":2,"conflict":order(1,"rush")})
        });
        books(t, 85, &[1, 2], &pages);
        pages.push(json!({"slot":pages.len(),"ticket":ticket(3,"regular")}));
        books(t, 100, &[1, 2], &pages);
    }
}

#[test]
fn losing_page_requires_an_earlier_different_binding() -> Result<()> {
    let t = film("paxos", "together")?;
    let two = NodeId(2);
    let spec = t
        .projection
        .header
        .as_ref()
        .unwrap()
        .nodes
        .iter()
        .find(|s| s.node == two)
        .unwrap();
    let saves = &t.projection.persistent[&two];
    let i = saves
        .iter()
        .position(|r| r["published"]["slot"] == 1)
        .unwrap();
    for bad in [
        json!({"slot":1,"conflict":order(1,"regular")}),
        json!({"slot":1,"conflict":order(2,"rush")}),
        json!({"slot":1,"conflict":order(1,"rush"),"ticket":null}),
    ] {
        let mut copy = saves[..i].to_vec();
        copy.push(json!({"published":bad}));
        assert!(scenarios::timed_factory(spec, &copy).is_err());
    }
    // Even at the expected slot a conflict cannot open the book.
    assert!(
        scenarios::timed_factory(
            spec,
            &[json!({"published":{"slot":0,"conflict":order(1,"rush")}})]
        )
        .is_err()
    );
    Ok(())
}
