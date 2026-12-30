//! The Quiet Desk after learner repair. See docs/quiet-desk.md.
#[path = "support/pages.rs"]
pub mod pages;
use quorum::{
    Incarnation, NodeId, Result, Simulator,
    multi_paxos::Ballot,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape, timed_paxos_account,
};
use serde_json::{Value, json};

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
    let cut = Tape::read(&tape::encode(s.rows()))?;
    let mut expected = vec![ask(1)];
    if !short {
        expected.push(ask(2));
    }
    // Freeze the target before letting the simulator take another step.
    let target = if alg == "raft" {
        expected = std::iter::once(json!(["noop"]))
            .chain(expected.into_iter().map(|o| json!(["cmd", o])))
            .collect();
        raft_target(&cut)
    } else {
        timed_paxos_account::desks(&cut)?.prefix(Ballot(1, ZERO), Incarnation(0))?
    };
    assert_eq!(target, expected);
    let opening = pages::entries(&cut).unwrap();
    assert_eq!(opening[&ZERO], target);
    assert_eq!(opening[&TWO], target[..target.len() - usize::from(!short)]);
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
    if alg == "paxos" {
        let reading = timed_paxos_account::desks(&t)?;
        if replace {
            assert!(reading.prefix(Ballot(1, ZERO), Incarnation(0)).is_err());
            assert_eq!(
                reading.prefix(Ballot(1, NodeId(1)), Incarnation(0))?,
                target
            );
        } else {
            assert_eq!(reading.prefix(Ballot(1, ZERO), Incarnation(0))?, target);
        }
    }
    let books = pages::entries(&t).unwrap();
    assert_eq!(books[&ZERO], target);
    assert_eq!(books[&NodeId(1)], target);
    assert_eq!(books[&TWO], target);
    for n in &t.projection.header.as_ref().unwrap().nodes {
        scenarios::timed_factory(n, &t.projection.persistent[&n.node])?;
    }
    Ok(t)
}

// Only the first term in these films: no truncation, replacement
// of Zero or One, or competing term. Read disk appends, not pages.
// Check the follower's disk at Send and credit Zero only at dispatch.
fn raft_target(t: &Tape) -> Vec<Value> {
    let mut logs = [vec![], vec![]];
    let mut votes = [false; 2];
    let mut terms = [0; 2];
    let mut leader = false;
    let mut through = 0;
    for r in &t.rows {
        let f = &r.fields;
        if r.what == "crash" {
            assert_eq!(f["node"], TWO.0);
        }
        if r.what == "result" && f["outcome"] == "fulfilled" && f["node"].as_u64().unwrap() < 2 {
            let n = f["node"].as_u64().unwrap() as usize;
            if r.why == "save"
                && let Some(p) = f["record"].get("protocol")
            {
                assert_eq!(p["term"], 1);
                match p["record"].as_str().unwrap() {
                    "current_term" => terms[n] = 1,
                    "cleared_vote" => votes[n] = false,
                    "voted_for" => {
                        assert_eq!(p["voted_for"], 0);
                        votes[n] = true;
                    }
                    "tagged_log_append" => {
                        assert!(leader);
                        logs[n].push(p["entry"].clone());
                    }
                    other => panic!("not an append-only opening: {other}"),
                }
            }
            if r.why == "send" && n == 1 && f["to"] == 0 {
                let m = &f["message"];
                match m["type"].as_str().unwrap() {
                    "request_vote_response" => {
                        assert_eq!(terms, [1, 1]);
                        assert_eq!(votes, [true, true]);
                    }
                    "append_entries_response" if m["success"] == true => {
                        let request = &t.rows
                            [t.projection.input_lines[&r.get("parent_input_id").unwrap()] - 1];
                        assert_eq!(request.fields["from"], ZERO.0);
                        let append = &request.fields["message"];
                        assert_eq!(append["type"], "append_entries");
                        assert_eq!(append["term"], 1);
                        assert_eq!(append["leader"], ZERO.0);
                        let prev = append["prev"]["index"].as_i64().unwrap();
                        assert_eq!(append["prev"]["term"], if prev == -1 { 0 } else { 1 });
                        let start = usize::try_from(prev + 1).unwrap();
                        let entries = append["entries"].as_array().unwrap();
                        let len = start + entries.len();
                        assert_eq!(m["match_index"], len as i64 - 1);
                        for (wire, entry) in entries.iter().zip(&logs[0][start..len]) {
                            assert_eq!(wire, &json!([1, entry]));
                        }
                        assert_eq!(logs[0][..len], logs[1][..len]);
                    }
                    _ => (),
                }
            }
        }
        if r.what == "dispatch" && r.why == "message" && f["from"] == 1 && f["to"] == 0 {
            let m = &f["message"];
            if m == &json!({"type":"request_vote_response","term":1,"voter":1,"granted":true}) {
                leader = true;
            }
            if m["type"] == "append_entries_response" && m["success"] == true {
                assert!(leader);
                assert_eq!(m["term"], 1);
                assert_eq!(m["follower"], 1);
                through = through.max(m["match_index"].as_u64().unwrap() as usize + 1);
            }
        }
    }
    logs[0][..through].to_vec()
}
#[test]
fn quiet_cycle() -> Result<()> {
    let replace = film("paxos", false, true)?;
    let short = film("paxos", true, false)?;
    let stable = film("paxos", false, false)?;
    // At the first post-restart heartbeat the old ballot-only
    // histories finally diverge. Even the input numbers match.
    let heard = |t: &Tape| {
        t.projection
            .timed_inputs
            .values()
            .filter(|i| i.to == TWO && i.observed_at.0 < 44)
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(heard(&short), heard(&stable));
    for (t, len) in [(&short, 1), (&stable, 2), (&replace, 2)] {
        let pulse = t
            .projection
            .timed_inputs
            .values()
            .find(|i| i.to == TWO && i.observed_at.0 == 44)
            .unwrap();
        assert_eq!(pulse.input_id.0, 60);
        assert_eq!(
            pulse.event,
            quorum::time::Event::Message {
                from: ZERO,
                payload: json!({"type":"heartbeat","ballot":[1,0],"prefix_len":len})
            }
        );
    }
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
    assert_eq!(pages(&stable, TWO), [(30, 1), (46, 2)]);
    assert_eq!(pages(&replace, TWO), [(30, 1), (46, 2)]);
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
    assert_eq!(pad[5]["duplicate"]["ticket"], pad[3]["accepted"]["ticket"]);
    assert_eq!(
        short.projection.persistent[&ADA]
            .iter()
            .filter(|r| r.get("duplicate").is_some())
            .count(),
        3
    );
    // Price the quiet interval separately from Ada's later lookup.
    for (t, lag) in [(&short, false), (&stable, true), (&replace, true)] {
        let mut beats = 0;
        let mut repair = vec![];
        for r in t
            .rows
            .iter()
            .filter(|r| r.when > 42 && r.when < 94 && r.what == "result" && r.why == "send")
        {
            let m = &r.fields["message"];
            if m["type"] == "heartbeat" {
                beats += 1;
            } else {
                repair.push((
                    r.when,
                    r.get::<NodeId>("node")?,
                    r.get::<NodeId>("to")?,
                    m["type"].as_str().unwrap(),
                    m["slot"].as_u64().unwrap(),
                ));
            }
        }
        assert_eq!(beats, 26);
        if lag {
            assert_eq!(
                repair,
                [(44, TWO, ZERO, "ask", 1), (45, ZERO, TWO, "chosen", 1)]
            );
        } else {
            assert!(repair.is_empty());
        }
    }
    println!(
        "Paxos: ballot and length at 44. One question for slot 1, page at 46, no further questions."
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
    // Both disks already contain the entry when the reply arrives.
    // Only dispatch gives Zero the evidence. No Commit yet.
    let heard = long_book
        .rows
        .iter()
        .position(|r| {
            r.what == "dispatch"
                && r.why == "message"
                && r.fields["from"] == 1
                && r.fields["message"]["match_index"] == 2
        })
        .unwrap();
    let before = Tape::read(&tape::encode(&long_book.rows[..heard]))?;
    let after = Tape::read(&tape::encode(&long_book.rows[..=heard]))?;
    assert_eq!(before.projection.persistent, after.projection.persistent);
    assert_eq!(raft_target(&before).len(), 2);
    assert_eq!(raft_target(&after).len(), 3);
    assert_eq!(pages::entries(&after).unwrap()[&ZERO].len(), 2);
    let order = json!({"name":{"customer":"Ada","order":2},"work":"regular"});
    for (t, long) in [(&long_book, true), (&short_book, false)] {
        let i = t
            .projection
            .timed_inputs
            .values()
            .find(|i| i.to == TWO && i.observed_at.0 > 42)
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
