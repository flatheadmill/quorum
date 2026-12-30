//! The opening referee knows one order. The independent page reader
//! below also handles retries, conflicts, more customers and recovery.
use quorum::{
    Context, Desire, NodeId, Result, Simulator,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape,
    time::{self, Input, Schedule},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

const ZERO: NodeId = NodeId(0);
const ADA: NodeId = NodeId(3);

fn order() -> Value {
    json!({"name":{"customer":"Ada","order":1},"work":"regular"})
}

fn reply() -> Value {
    json!({"attempt":7,"ticket":{"order":order(),"number":1}})
}

#[derive(Debug, PartialEq)]
enum Fault {
    Claim,
    Page,
    Route,
    Answer,
    Receipt,
}
use Fault::*;

// Tape::read has already matched each envelope, arrival and dispatch.
// Use only completed evidence available up to this row, never final maps.
fn check(t: &Tape, raft: bool) -> std::result::Result<(), (u64, Fault)> {
    let ask = json!({"attempt":7,"submit":order()});
    let answer = reply();
    let mut claims = BTreeSet::new();
    let mut cursors = BTreeMap::<NodeId, u64>::new();
    let mut asked = false;
    let mut submitted = false;
    let mut admitted = false;
    let mut sent = false;
    let mut delivered = None;
    let mut accepted = false;
    for r in &t.rows {
        let f = &r.fields;
        let line = r.seq + 1;
        if r.what == "dispatch" && r.why == "message" {
            if f["from"] == ADA.0 {
                if !submitted || f["to"] != ZERO.0 || f["message"] != ask {
                    return Err((line, Route));
                }
                admitted = true;
            }
            if f["to"] == ADA.0 {
                if !sent || f["from"] != ZERO.0 || f["message"] != answer {
                    return Err((line, Route));
                }
                delivered = Some(&f["input_id"]);
            }
        }
        if r.what != "result" || f["outcome"] != "fulfilled" {
            continue;
        }
        let n: NodeId = r.get("node").unwrap();
        match r.why.as_str() {
            "save" if n == ADA => {
                let record = &f["record"];
                if let Some(q) = record.get("asked") {
                    if asked || q != &ask {
                        return Err((line, Route));
                    }
                    asked = true;
                } else {
                    if accepted
                        || delivered != Some(&f["parent_input_id"])
                        || record != &json!({"accepted":answer})
                    {
                        return Err((line, Receipt));
                    }
                    accepted = true;
                }
            }
            "commit" => {
                let slot = f["slot"].as_u64().unwrap();
                let entry = match (raft, slot) {
                    (true, 0) => json!(["noop"]),
                    (true, 1) => json!(["cmd", order()]),
                    (false, 0) => order(),
                    _ => return Err((line, Claim)),
                };
                if f["entry"] != entry {
                    return Err((line, Claim));
                }
                claims.insert((n, slot));
            }
            "save" if f["record"].get("published").is_some() => {
                let next = cursors.entry(n).or_default();
                let ticket = if raft && *next == 0 {
                    Value::Null
                } else {
                    answer["ticket"].clone()
                };
                if !claims.contains(&(n, *next))
                    || f["record"] != json!({"published":{"slot":*next,"ticket":ticket}})
                {
                    return Err((line, Page));
                }
                *next += 1;
            }
            "send" if n == ADA => {
                if !asked || submitted || f["to"] != ZERO.0 || f["message"] != ask {
                    return Err((line, Route));
                }
                submitted = true;
            }
            "send" if f["to"] == ADA.0 => {
                if n != ZERO || !admitted || sent {
                    return Err((line, Route));
                }
                if cursors.get(&n) != Some(&(1 + u64::from(raft))) || f["message"] != answer {
                    return Err((line, Answer));
                }
                sent = true;
            }
            _ => (),
        }
    }
    Ok(())
}

#[test]
fn check_all_three_endings() -> Result<()> {
    for (protocol, raft) in [("raft", true), ("paxos", false)] {
        for ending in ["claim", "held", "delivered"] {
            let name = format!("one-order-{protocol}-{ending}");
            let s = scenarios::capture(&name, Box::new(io::sink()))?;
            let t = Tape::read(&tape::encode(s.rows()))?;
            assert_eq!(check(&t, raft), Ok(()));
        }
    }
    Ok(())
}

// Test doubles change the answer BEFORE the world records or drains it.
// No editing a tape, no manufactured transport rows.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    Normal,
    AskBeforeSave,
    SkipClaim,
    ExtraField,
    SendFirst,
    WrongNumber,
    InventReceipt,
    HideConflict,
}
use Change::*;
struct Double(Change, Box<dyn time::Node>);
impl time::Node for Double {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let mut out = vec![];
        let schedule = self
            .1
            .receive(&mut Context::new(ctx.node_id, &mut out), input);
        if ctx.node_id == ZERO
            && let Some(i) = out
                .iter()
                .position(|d| matches!(d, Desire::Send { to: ADA, .. }))
        {
            match self.0 {
                SkipClaim => {
                    assert!(matches!(out.remove(i - 2), Desire::Commit { .. }));
                }
                SendFirst => out.swap(i - 1, i),
                WrongNumber => {
                    if let Desire::Send { message, .. } = &mut out[i] {
                        message["ticket"]["number"] = json!(2);
                    }
                }
                _ => (),
            }
        }
        if self.0 == AskBeforeSave
            && ctx.node_id == ADA
            && matches!(input.event, time::Event::Client(_))
        {
            assert!(matches!(
                out.as_slice(),
                [Desire::Save { .. }, Desire::Send { .. }]
            ));
            out.swap(0, 1);
        }
        for d in out {
            match d {
                Desire::Save { record }
                    if self.0 == HideConflict
                        && ctx.node_id == ZERO
                        && record.pointer("/published/conflict").is_some() =>
                {
                    ctx.save(json!({"published":{"slot":record["published"]["slot"],"ticket":{"number":1,"order":order()}}}));
                }
                Desire::Save { record } => ctx.save(record),
                Desire::Send { to, message } => ctx.send(to, message),
                // Give every desk the same encoding bug so agreement alone
                // cannot catch it. Leave the opening no-op intact.
                Desire::Commit { slot, mut entry } if self.0 == ExtraField => {
                    match &mut entry {
                        Value::Array(items) if items[0] == "cmd" => items.push(json!("extra")),
                        Value::Object(order) => {
                            order.insert("extra".into(), json!(true));
                        }
                        _ => (),
                    }
                    ctx.commit(slot, entry);
                }
                Desire::Commit { slot, entry } => ctx.commit(slot, entry),
            }
        }
        if self.0 == InventReceipt
            && ctx.node_id == ADA
            && matches!(input.event, time::Event::Client(_))
        {
            ctx.save(json!({"accepted":reply()}));
        }
        schedule
    }
}

#[test]
fn replay_can_reproduce_a_mistake() -> Result<()> {
    for (protocol, raft) in [("raft", true), ("paxos", false)] {
        let mut saved = None;
        for (change, expected) in [
            (Normal, None),
            (AskBeforeSave, Some(Route)),
            (SkipClaim, Some(Page)),
            (ExtraField, Some(Claim)),
            (SendFirst, Some(Answer)),
            (WrongNumber, Some(Answer)),
            (InventReceipt, Some(Receipt)),
        ] {
            let mut h = scenarios::header(&format!("one-order-{protocol}-delivered"))?;
            h.scenario = format!("control-{protocol}-{change:?}");
            let factory =
                move |spec: &tape::NodeSpec, records: &[Value]| -> Result<Box<dyn time::Node>> {
                    Ok(Box::new(Double(
                        change,
                        scenarios::timed_factory(spec, records)?,
                    )))
                };
            let mut s = Simulator::timed(h, Box::new(io::sink()), factory)?;
            s.spawn_all()?;
            s.run(26)?;
            s.partition(NodeId(2), ZERO, 8)?;
            if change == InventReceipt {
                s.partition(ZERO, ADA, 8)?;
            }
            s.client_message(ADA, order())?;
            s.run(30)?;
            s.finalize("horizon")?;
            let t = Tape::read(&tape::encode(s.rows()))?;
            let report = replay::timed(&t, Mode::Strict, factory)?;
            assert_eq!(report.uncertified_answers, 0);
            let ordinary = replay::timed(&t, Mode::Strict, scenarios::timed_factory);
            if change == Normal {
                ordinary?;
            } else {
                assert!(ordinary.unwrap_err().contains("protocol divergence"));
            }
            // Recovery of the final desk state can't tell these histories apart.
            let records = &t.projection.persistent[&ZERO];
            assert_eq!(saved.get_or_insert_with(|| records.clone()), records);
            let header = t.projection.header.as_ref().unwrap();
            let zero = header.nodes.iter().find(|n| n.node == ZERO).unwrap();
            scenarios::timed_factory(zero, records)?;
            let verdict = check(&t, raft);
            if change == ExtraField {
                assert_eq!(pages::check(&t), Err(verdict.as_ref().unwrap_err().0));
            } else {
                assert_eq!(pages::check(&t).is_err(), change == SkipClaim);
            }

            println!("{protocol} {change:?}: strict replay passed; {verdict:?}");
            assert_eq!(verdict.err().map(|(_, reason)| reason), expected);
            let number = if change == WrongNumber { 2 } else { 1 };
            assert_eq!(
                t.projection.persistent[&ADA][1]["accepted"]["ticket"]["number"],
                number
            );
        }
    }
    Ok(())
}

#[path = "support/pages.rs"]
mod pages;

#[test]
fn every_published_page_matches_its_local_claim() -> Result<()> {
    for name in scenarios::names().filter(|name| {
        [
            "one-order-",
            "come-back-",
            "two-orders-",
            "another-desk-",
            "competing-offers-",
            "two-notebooks-",
            "old-vote-",
        ]
        .iter()
        .any(|p| name.starts_with(p))
    }) {
        let s = scenarios::capture(name, Box::new(io::sink()))?;
        let t = Tape::read(&tape::encode(s.rows()))?;
        assert_eq!(pages::check(&t), Ok(()), "{name}");
    }
    Ok(())
}

// A repeated regular job and a conflicting rush job take one page
// apiece and neither consumes another number. Swap just that Save.
#[test]
fn a_readable_page_can_describe_the_wrong_claim() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let name = format!("competing-offers-{protocol}-together");
        let real = scenarios::capture(&name, Box::new(io::sink()))?;
        let mut h = scenarios::header(&name)?;
        h.scenario = format!("disguised-conflict-{protocol}");
        let factory = |spec: &tape::NodeSpec, records: &[Value]| -> Result<Box<dyn time::Node>> {
            Ok(Box::new(Double(
                HideConflict,
                scenarios::timed_factory(spec, records)?,
            )))
        };
        let mut s = Simulator::timed(h, Box::new(io::sink()), factory)?;
        s.spawn_all()?;
        s.run(26)?;
        for work in ["regular", "rush"] {
            s.client_message(
                ADA,
                json!({"offer":{"name":{"customer":"Ada","order":1},"work":work},"at":ZERO}),
            )?;
        }
        s.run(36)?;
        s.client_message(
            ADA,
            json!({"name":{"customer":"Ada","order":2},"work":"rush"}),
        )?;
        s.run(46)?;
        s.finalize("horizon")?;
        let t = Tape::read(&tape::encode(s.rows()))?;
        assert_eq!(
            replay::timed(&t, Mode::Strict, factory)?.uncertified_answers,
            0
        );
        assert_eq!(t.projection.persistent[&ADA], real.persistent()[&ADA]);
        let spec = t
            .projection
            .header
            .as_ref()
            .unwrap()
            .nodes
            .iter()
            .find(|s| s.node == ZERO)
            .unwrap();
        scenarios::timed_factory(spec, &t.projection.persistent[&ZERO])?;
        let line = pages::check(&t).unwrap_err();
        let fake = &t.rows[line as usize - 1];
        let honest = &real.rows()[line as usize - 1];
        assert_eq!(
            honest.fields["record"]["published"]["conflict"]["work"],
            "rush"
        );
        assert_eq!(
            fake.fields["record"]["published"]["ticket"]["order"]["work"],
            "regular"
        );
        println!(
            "{protocol} line {line}: all Ada's notes match, Zero reopens, page contradicts the claim"
        );
    }
    Ok(())
}
