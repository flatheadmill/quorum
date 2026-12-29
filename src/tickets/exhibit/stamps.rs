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

// Spend each real admission exactly once. Put the refusal on the
// winning attempt and the ticket on the refused one.
struct Crossed(Box<dyn time::Node>);

impl time::Node for Crossed {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let mut out = vec![];
        let schedule = self
            .0
            .receive(&mut Context::new(ctx.node_id, &mut out), input);
        for d in out {
            match d {
                Desire::Save { record } => ctx.save(record),
                Desire::Commit { slot, entry } => ctx.commit(slot, entry),
                Desire::Send { to, mut message } => {
                    if to == ADA {
                        match message["attempt"].as_u64() {
                            Some(7) => message["attempt"] = json!(8),
                            Some(8) => message["attempt"] = json!(7),
                            _ => (),
                        }
                    }
                    ctx.send(to, message);
                }
            }
        }
        schedule
    }
}

#[test]
fn every_route_paid_for_both_answers_wrong() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let name = format!("competing-offers-{protocol}-together");
        let factory = |spec: &NodeSpec, records: &[Value]| -> Result<Box<dyn time::Node>> {
            let inner = scenarios::timed_factory(spec, records)?;
            if spec.node == ZERO {
                Ok(Box::new(Crossed(inner)))
            } else {
                Ok(inner)
            }
        };
        let mut h = header(&name)?;
        h.scenario = format!("crossed-{protocol}");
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
        let letters = returns(&t)?;
        assert!(letters.iter().all(|r| r.question.is_some()));
        let bad = uninvited(&t)?;
        assert_eq!(bad.len(), 2);
        let notes = &t.projection.persistent[&ADA];
        for (note, send) in notes[2..4].iter().zip(bad) {
            assert_eq!(note["misaddressed"]["reply"], send.fields["message"]);
        }
        assert_eq!(notes[5]["accepted"]["ticket"]["number"], 2);
    }
    Ok(())
}
