//! Put a real ticket on the wrong attempt. Change the desk, never the tape.
use super::*;
use crate::{
    Desire,
    projection::Tape,
    replay::{self, Mode},
    tape,
};

struct ExtraCopy {
    inner: Box<dyn time::Node>,
    stamp: u64,
}

impl time::Node for ExtraCopy {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let mut out = vec![];
        let schedule = self
            .inner
            .receive(&mut Context::new(ctx.node_id, &mut out), input);
        for d in out {
            match d {
                Desire::Save { record } => ctx.save(record),
                Desire::Commit { slot, entry } => ctx.commit(slot, entry),
                Desire::Send { to, message } => {
                    if to == ADA && message["attempt"] == 7 {
                        // A scripted bad stamp. Zero doesn't know this
                        // attempt yet. Ada will by the time it arrives.
                        let mut copy = message.clone();
                        copy["attempt"] = json!(self.stamp);
                        ctx.send(to, copy);
                    }
                    ctx.send(to, message);
                }
            }
        }
        schedule
    }
}

#[test]
fn two_stamps() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        for (ending, stamp) in [("overlap", 8), ("serial", 9)] {
            let name = format!("two-orders-{protocol}-{ending}");
            let factory =
                move |spec: &NodeSpec, records: &[Value]| -> Result<Box<dyn time::Node>> {
                    let inner = scenarios::timed_factory(spec, records)?;
                    if spec.node == ZERO && records.is_empty() {
                        Ok(Box::new(ExtraCopy { inner, stamp }))
                    } else {
                        Ok(inner)
                    }
                };
            let mut h = header(&name)?;
            h.scenario = format!("extra-copy-{protocol}-{ending}");
            let mut s = run_script(
                &name,
                Simulator::timed(h, Box::new(std::io::sink()), factory)?,
            )?;
            s.finalize("horizon")?;
            let t = Tape::read(&tape::encode(s.rows()))?;
            assert_eq!(
                replay::timed(&t, Mode::Strict, factory)?.uncertified_answers,
                0
            );
            let bad = uninvited(&t)?;
            assert_eq!(bad.len(), 1);
            let send = bad[0];
            assert_eq!(send.when, 29);
            assert_eq!(send.fields["message"]["attempt"], stamp);
            let notes = &t.projection.persistent[&ADA];
            assert_eq!(notes.len(), 7);
            let first =
                json!({"number":1,"order":{"name":{"customer":"Ada","order":1},"work":"regular"}});
            let second = json!({"name":{"customer":"Ada","order":2},"work":"regular"});
            assert!(notes[..4].iter().any(|v| v["accepted"]["ticket"] == first));
            assert!(notes[..4].contains(&json!({"asked":{"attempt":stamp,"submit":second}})));

            let wrong = json!({"attempt":stamp,"ticket":first});
            assert_eq!(
                notes[4],
                json!({"misaddressed":{"expected":second["name"],"reply":wrong}})
            );
            assert_eq!(notes[5], json!({"duplicate":{"attempt":7,"ticket":first}}));
            assert_eq!(
                notes[6],
                json!({"accepted":{"attempt":stamp,"ticket":{"order":second,"number":2}}})
            );

            // Bind each decision to the actual dispatch. The two letters
            // at 90 came down the same road in the same delivery batch.
            let decisions: Vec<_> = t
                .rows
                .iter()
                .filter(|r| {
                    r.what == "result"
                        && r.why == "save"
                        && r.fields["node"] == ADA.0
                        && r.when >= 90
                })
                .collect();
            assert_eq!(decisions.len(), 3);
            for (r, (at, letter)) in decisions.iter().zip([
                (90, &wrong),
                (90, &notes[5]["duplicate"]),
                (97, &notes[6]["accepted"]),
            ]) {
                let id: InputId = r.get("parent_input_id")?;
                let input = &t.projection.timed_inputs[&id];
                assert_eq!(input.to, ADA);
                assert_eq!(
                    input.event,
                    Event::Message {
                        from: ZERO,
                        payload: letter.clone()
                    }
                );
                assert_eq!(r.when, at);
                println!("{name} line {}: {}", r.seq + 1, r.fields["record"]);
            }
        }
    }
    Ok(())
}

// The same desk number can name two different lives. A dispatched request
// licenses one return on that path in that life. Pending mail survives;
// this check is at send, not arrival. Two listeners can both use stamp 7.
fn returns(t: &Tape) -> Result<Vec<Letter<'_>>> {
    let mut admitted = BTreeMap::new();
    let mut letters = vec![];
    let nodes = &t.projection.header.as_ref().unwrap().nodes;
    let is_desk = |id| nodes.iter().any(|s| s.node == id && s.algorithm == DESK);
    for r in &t.rows {
        let f = &r.fields;
        let path = match (r.what.as_str(), r.why.as_str()) {
            ("dispatch", "message") => (r.get::<NodeId>("to")?, r.get::<NodeId>("from")?),
            ("result", "send") if f["outcome"] == "fulfilled" => (r.get("node")?, r.get("to")?),
            _ => continue,
        };
        if !is_desk(path.0) || is_desk(path.1) {
            continue;
        }
        let key = (
            path,
            r.get::<crate::Incarnation>("incarnation")?,
            f["message"]["attempt"].as_u64().unwrap(),
        );
        if r.what == "dispatch" {
            assert!(admitted.insert(key, r).is_none());
        } else {
            letters.push(Letter {
                question: admitted.remove(&key),
                answer: r,
            });
        }
    }
    Ok(letters)
}

#[test]
fn old_letters_can_cross_but_old_paths_cannot_be_reused() -> Result<()> {
    for name in NAMES {
        let s = capture(name, Box::new(std::io::sink()))?;
        let t = Tape::read(&tape::encode(s.rows()))?;
        assert!(uninvited(&t)?.is_empty(), "{name}");
    }
    for protocol in ["paxos", "raft"] {
        let name = format!("come-back-{protocol}-claim");
        let factory = |spec: &NodeSpec, records: &[Value]| -> Result<Box<dyn time::Node>> {
            let inner = scenarios::timed_factory(spec, records)?;
            if spec.node == ZERO && !records.is_empty() {
                Ok(Box::new(BorrowPath(inner)))
            } else {
                Ok(inner)
            }
        };
        let mut h = header(&name)?;
        h.scenario = format!("borrow-path-{protocol}");
        let mut s = run_script(
            &name,
            Simulator::timed(h, Box::new(std::io::sink()), factory)?,
        )?;
        s.finalize("horizon")?;
        let t = Tape::read(&tape::encode(s.rows()))?;
        assert_eq!(
            replay::timed(&t, Mode::Strict, factory)?.uncertified_answers,
            0
        );
        let bad = uninvited(&t)?;
        assert_eq!(bad.len(), 1);
        let row = bad[0];
        assert_eq!(row.fields["incarnation"], 1);
        assert_eq!(row.fields["message"]["attempt"], 7);
        let notes = &t.projection.persistent[&ADA];
        assert_eq!(notes[2]["unknown"]["attempt"], 8);
        assert_eq!(notes[3]["accepted"], row.fields["message"]);
        assert_eq!(notes[5]["duplicate"]["attempt"], 9);
        println!(
            "{protocol}: Ada accepted the true ticket on attempt 7; unauthorized send at {}",
            row.seq + 1
        );
    }
    Ok(())
}

// The old desk never sent this reply. Its replacement really did publish
// the ticket, but borrows the original attempt from the script.
struct BorrowPath(Box<dyn time::Node>);
impl time::Node for BorrowPath {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let mut out = vec![];
        let schedule = self
            .0
            .receive(&mut Context::new(ctx.node_id, &mut out), input);
        for d in out {
            match d {
                Desire::Save { record } => {
                    ctx.save(&record);
                    if let Some(ticket) =
                        record.pointer("/published/ticket").filter(|v| !v.is_null())
                    {
                        ctx.send(ADA, json!({"attempt":7,"ticket":ticket}));
                    }
                }
                Desire::Commit { slot, entry } => ctx.commit(slot, entry),
                Desire::Send { to, message } => ctx.send(to, message),
            }
        }
        schedule
    }
}

struct Letter<'a> {
    question: Option<&'a tape::Event>,
    answer: &'a tape::Event,
}

impl Letter<'_> {
    // Check correspondence, not the truth of a ticket number. A lookup
    // asks for a name. A submission asks about particular work as well.
    fn answers_question(&self) -> bool {
        let Some(dispatch) = self.question else {
            return false;
        };
        let ask = &dispatch.fields["message"];
        let reply = &self.answer.fields["message"];
        if let Some(order) = ask.get("submit") {
            reply.pointer("/ticket/order") == Some(order) || reply.get("conflict") == Some(order)
        } else if let Some(name) = ask.get("lookup") {
            reply.pointer("/ticket/order/name") == Some(name) || reply.get("unknown") == Some(name)
        } else {
            panic!("unexpected question on a customer road")
        }
    }
}

fn uninvited(t: &Tape) -> Result<Vec<&tape::Event>> {
    Ok(returns(t)?
        .into_iter()
        .filter(|letter| !letter.answers_question())
        .map(|letter| letter.answer)
        .collect())
}

// Spend each real admission once. Change only the stamp or only
// the destination. No extra or fabricated ticket.
#[derive(Clone, Copy)]
enum Swap {
    Stamps,
    Recipients,
}
struct Crossed {
    desk: Box<dyn time::Node>,
    swap: Swap,
}

impl time::Node for Crossed {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let mut out = vec![];
        let schedule = self
            .desk
            .receive(&mut Context::new(ctx.node_id, &mut out), input);
        for d in out {
            match d {
                Desire::Save { record } => ctx.save(record),
                Desire::Commit { slot, entry } => ctx.commit(slot, entry),
                Desire::Send {
                    mut to,
                    mut message,
                } => {
                    match self.swap {
                        Swap::Stamps if to == ADA => match message["attempt"].as_u64() {
                            Some(7) => message["attempt"] = json!(8),
                            Some(8) => message["attempt"] = json!(7),
                            _ => (),
                        },
                        Swap::Recipients if to == ADA => to = BOB,
                        Swap::Recipients if to == BOB => to = ADA,
                        _ => (),
                    }
                    ctx.send(to, message);
                }
            }
        }
        schedule
    }
}

fn crossed(name: &str, swap: Swap) -> Result<Tape> {
    let factory = move |spec: &NodeSpec, records: &[Value]| -> Result<Box<dyn time::Node>> {
        let desk = scenarios::timed_factory(spec, records)?;
        if spec.node == ZERO {
            Ok(Box::new(Crossed { desk, swap }))
        } else {
            Ok(desk)
        }
    };
    let mut h = header(name)?;
    h.scenario = format!("crossed-{name}");
    let mut s = run_script(
        name,
        Simulator::timed(h, Box::new(std::io::sink()), factory)?,
    )?;
    s.finalize("horizon")?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(
        replay::timed(&t, Mode::Strict, factory)?.uncertified_answers,
        0
    );
    assert!(returns(&t)?.iter().all(|r| r.question.is_some()));
    assert_eq!(uninvited(&t)?.len(), 2);
    Ok(t)
}

#[test]
fn every_route_paid_for_both_answers_wrong() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let name = format!("competing-offers-{protocol}-together");
        let t = crossed(&name, Swap::Stamps)?;
        let notes = &t.projection.persistent[&ADA];
        for (note, send) in notes[2..4].iter().zip(uninvited(&t)?) {
            assert_eq!(note["misaddressed"]["reply"], send.fields["message"]);
        }
        assert_eq!(notes[5]["accepted"]["ticket"]["number"], 2);
    }
    Ok(())
}

#[test]
fn both_customers_used_seven() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        for first in ["ada", "bob"] {
            let name = format!("two-notebooks-{protocol}-{first}-first");
            let ordinary = capture(&name, Box::new(std::io::sink()))?;
            let original = Tape::read(&tape::encode(ordinary.rows()))?;
            let t = crossed(&name, Swap::Recipients)?;
            for desk in [ZERO, ONE, TWO] {
                assert_eq!(
                    original.projection.persistent[&desk],
                    t.projection.persistent[&desk]
                );
            }
            let genuine = returns(&original)?;
            assert_eq!(genuine.len(), 2);
            for (good, bad) in genuine.iter().zip(uninvited(&t)?) {
                assert!(good.answers_question());
                assert_eq!(good.answer.fields["message"], bad.fields["message"]);
                assert_eq!(bad.fields["message"]["attempt"], 7);
                let to = bad.get::<NodeId>("to")?;
                assert_ne!(to, good.answer.get::<NodeId>("to")?);
                let notes = &t.projection.persistent[&to];
                assert_eq!(notes.len(), 2);
                assert_eq!(notes[1]["misaddressed"]["reply"], bad.fields["message"]);
                // Could a real answer still spend that stamp? Give a rebuilt
                // notebook the genuine dispatch from the ordinary history.
                let spec = original
                    .projection
                    .header
                    .as_ref()
                    .unwrap()
                    .nodes
                    .iter()
                    .find(|s| s.node == to)
                    .unwrap();
                let mut reader = scenarios::timed_factory(spec, notes)?;
                let dispatch = original
                    .rows
                    .iter()
                    .find(|r| r.what == "dispatch" && r.why == "message" && r.fields["to"] == to.0)
                    .unwrap();
                let mut out = vec![];
                reader.receive(&mut Context::new(to, &mut out), &dispatch.timed_input()?);
                let record = original.projection.persistent[&to][1].clone();
                assert!(record.get("accepted").is_some());
                assert_eq!(out, [Desire::Save { record }]);
            }
        }
    }
    Ok(())
}
