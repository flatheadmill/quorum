//! The advertised length cannot set the test's finish line.
#[path = "support/pages.rs"]
pub mod pages;
use quorum::{
    Context, Desire, Incarnation, NodeId, Result, Simulator,
    multi_paxos::Ballot,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape, time, timed_paxos_account,
};
use serde_json::{Value, json};
const ZERO: NodeId = NodeId(0);
const TWO: NodeId = NodeId(2);
const ADA: NodeId = NodeId(3);

struct Understate(Box<dyn time::Node>);
impl time::Node for Understate {
    fn receive(&mut self, ctx: &mut Context, input: &time::Input) -> Option<time::Schedule> {
        let mut effects = vec![];
        let next = self
            .0
            .receive(&mut Context::new(ctx.node_id, &mut effects), input);
        for d in effects {
            match d {
                Desire::Send { to, mut message } => {
                    if to == TWO && message["type"] == "heartbeat" {
                        message["prefix_len"] = json!(0);
                    }
                    ctx.send(to, message);
                }
                Desire::Save { record } => ctx.save(record),
                Desire::Commit { slot, entry } => ctx.commit(slot, entry),
            }
        }
        next
    }
}
fn understate(spec: &tape::NodeSpec, records: &[Value]) -> Result<Box<dyn time::Node>> {
    let node = scenarios::timed_factory(spec, records)?;
    if spec.node == ZERO {
        Ok(Box::new(Understate(node)))
    } else {
        Ok(node)
    }
}

#[test]
fn no_wrong_answers_and_no_progress() -> Result<()> {
    for low in [false, true] {
        let mut h = scenarios::header("one-order-paxos-claim")?;
        h.scenario = "empty-reader".into();
        let open = if low {
            understate
        } else {
            scenarios::timed_factory
        };
        let mut s = Simulator::timed(h, Box::new(std::io::sink()), open)?;
        s.spawn_all()?;
        s.run(26)?;
        s.crash(TWO)?;
        let mut orders = vec![];
        for n in 1..=5 {
            let order = json!({"name":{"customer":"Ada","order":n},"work":"regular"});
            s.client_message(ADA, &order)?;
            orders.push(order);
        }
        s.run(30)?;
        assert!(s.pending().is_empty());
        s.recover(TWO)?;
        let cut = Tape::read(&tape::encode(s.rows()))?;
        let target = timed_paxos_account::desks(&cut)?.prefix(Ballot(1, ZERO), Incarnation(0))?;
        assert_eq!(target, orders);
        assert!(pages::entries(&cut).unwrap()[&TWO].is_empty());

        // At most four to the next pulse, one to deliver it and
        // two for the round trip. Then one position per four ticks.
        let deadline = s.tick() + 4 * target.len() as u64 + 3;
        s.run(deadline)?;
        s.finalize("horizon")?;
        let t = Tape::read(&tape::encode(s.rows()))?;
        assert_eq!(
            replay::timed(&t, Mode::Strict, open)?.uncertified_answers,
            0
        );
        assert_eq!(
            timed_paxos_account::desks(&t)?.prefix(Ballot(1, ZERO), Incarnation(0))?,
            target
        );
        let books = pages::entries(&t).unwrap();
        assert_eq!(books[&ZERO], target);
        assert_eq!(books[&NodeId(1)], target);
        if low {
            assert!(books[&TWO].is_empty());
        } else {
            assert_eq!(books[&TWO], target);
        }
    }
    Ok(())
}

// Two missed slot 1. Hold its question just long enough to learn
// slots 2..5 first. The reply now releases five pages in one turn.
#[test]
fn interrupt_the_repair() -> Result<()> {
    let order = |n| json!({"name":{"customer":"Ada","order":n},"work":"regular"});
    for completed in 0usize..=6 {
        let mut h = scenarios::header("one-order-paxos-claim")?;
        h.scenario = "repair-cut".into();
        let mut s = Simulator::timed(h, Box::new(std::io::sink()), scenarios::timed_factory)?;
        s.spawn_all()?;
        s.run(26)?;
        s.client_message(ADA, order(1))?;
        s.run(38)?;
        s.crash(TWO)?;
        s.client_message(ADA, order(2))?;
        s.run(42)?;
        s.recover(TWO)?;
        s.partition(TWO, ZERO, 5)?;
        for n in 3..=6 {
            s.client_message(ADA, order(n))?;
        }
        s.run(47)?;
        let id = s.next_input_id();
        s.arm_crash(TWO, id, completed)?;
        s.run(48)?;
        assert!(s.live_incarnation(TWO).is_none());
        s.recover(TWO)?;
        let opened = Tape::read(&tape::encode(s.rows()))?;
        let target =
            timed_paxos_account::desks(&opened)?.prefix(Ballot(1, ZERO), Incarnation(0))?;
        assert_eq!(target, (1..=6).map(order).collect::<Vec<_>>());
        // One claim, then five Saves. The claim alone buys nothing
        // across restart. Only a completed page saves a question.
        let kept = 1 + completed.saturating_sub(1);
        assert_eq!(pages::entries(&opened).unwrap()[&TWO], target[..kept]);
        s.run(86)?;
        s.finalize("horizon")?;
        let t = Tape::read(&tape::encode(s.rows()))?;
        assert_eq!(
            replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
            0
        );
        assert_eq!(
            timed_paxos_account::desks(&t)?.prefix(Ballot(1, ZERO), Incarnation(0))?,
            target
        );
        let books = pages::entries(&t).unwrap();
        let deadline = 48 + 4 * (6 - kept) as u64 + 3;
        let due = t.rows.partition_point(|r| r.when <= deadline);
        let due = Tape::read(&tape::encode(&t.rows[..due]))?;
        assert_eq!(pages::entries(&due).unwrap()[&TWO], target);
        for desk in [ZERO, NodeId(1), TWO] {
            assert_eq!(books[&desk], target);
            let spec = t
                .projection
                .header
                .as_ref()
                .unwrap()
                .nodes
                .iter()
                .find(|n| n.node == desk)
                .unwrap();
            scenarios::timed_factory(spec, &t.projection.persistent[&desk])?;
        }
        let mut questions = vec![];
        let mut bytes = 0;
        let mut pulses = 0;
        for r in &t.rows {
            if r.when <= 48 || r.what != "result" || r.why != "send" {
                continue;
            }
            let m = &r.fields["message"];
            let size = serde_json::to_vec(m).unwrap().len();
            match m["type"].as_str() {
                Some("heartbeat") => pulses += size,
                Some("ask") => {
                    questions.push(m["slot"].as_u64().unwrap());
                    bytes += size;
                }
                Some("chosen") => bytes += size,
                other => panic!("unexpected traffic {other:?}"),
            }
        }
        assert_eq!(questions, (kept as u64..6).collect::<Vec<_>>());
        println!(
            "Kept {kept} of six: asks {questions:?}, {bytes} repair bytes, {pulses} heartbeat bytes."
        );
    }
    Ok(())
}

// Two voted for regular before it went down. The new ballot and
// length are identical whether regular or rush actually won.
#[test]
fn an_old_vote_does_not_earn_a_page() -> Result<()> {
    let one = NodeId(1);
    let regular = json!({"name":{"customer":"Ada","order":1},"work":"regular"});
    let mut common = None;
    for work in ["regular", "rush"] {
        let name = format!("old-vote-paxos-{work}");
        let s = scenarios::capture(&name, Box::new(std::io::sink()))?;
        let t = Tape::read(&tape::encode(s.rows()))?;
        let start = t.rows.partition_point(|r| r.when <= 61);
        let cut = Tape::read(&tape::encode(&t.rows[..start]))?;
        let target = timed_paxos_account::desks(&cut)?.prefix(Ballot(1, one), Incarnation(1))?;
        assert_eq!(target, [json!({"name":regular["name"],"work":work})]);
        assert!(pages::entries(&cut).unwrap()[&TWO].is_empty());
        let disk = &cut.projection.persistent[&TWO];
        assert!(disk.contains(
            &json!({"protocol":{"record":"accepted","ballot":[1,0],"slot":0,"value":regular}})
        ));
        assert_eq!(
            replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
            0
        );
        timed_paxos_account::desks(&t)?;
        let seen = t
            .projection
            .timed_inputs
            .values()
            .filter(|i| i.to == TWO && i.observed_at.0 < 67)
            .cloned()
            .collect::<Vec<_>>();
        if let Some(previous) = common {
            assert_eq!(seen, previous);
        }
        common = Some(seen);
        let ask = t
            .rows
            .iter()
            .find(|r| {
                r.what == "result"
                    && r.why == "send"
                    && r.fields["node"] == TWO.0
                    && r.fields["message"]["type"] == "ask"
            })
            .unwrap();
        assert_eq!(ask.when, 65);
        assert_eq!(
            ask.fields["message"],
            json!({"type":"ask","ballot":[1,1],"slot":0})
        );
        let answer = t
            .rows
            .iter()
            .position(|r| {
                r.what == "dispatch"
                    && r.why == "message"
                    && r.fields["to"] == TWO.0
                    && r.fields["message"]["type"] == "chosen"
            })
            .unwrap();
        assert_eq!(t.rows[answer].when, 67);
        assert_eq!(t.rows[answer].fields["message"]["value"], target[0]);
        let before = Tape::read(&tape::encode(&t.rows[..answer]))?;
        assert!(pages::entries(&before).unwrap()[&TWO].is_empty());
        let end = t.rows.partition_point(|r| r.when <= 67);
        let due = Tape::read(&tape::encode(&t.rows[..end]))?;
        assert_eq!(pages::entries(&due).unwrap()[&TWO], target);
    }
    Ok(())
}
