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
