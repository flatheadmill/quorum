use super::*;
use crate::{Context, Simulator, replay, scenarios, tape, time};

const ZERO: NodeId = NodeId(0);
const ONE: NodeId = NodeId(1);
const TWO: NodeId = NodeId(2);
const ADA: NodeId = NodeId(3);
const BALLOT: Ballot = Ballot(1, ZERO);

fn order(n: u64) -> Value {
    json!({"name":{"customer":"Ada","order":n},"work":"regular"})
}

#[derive(Clone, Copy)]
enum Control {
    Stock,
    ReplyFirst,
    Gap,
    EarlyChosen,
    WrongClaim,
    OldSlot,
    WrongAnswer,
    HintClaim,
    Exaggerate,
    AnswerEarly,
}

struct Change(Box<dyn time::Node>, Control);
impl time::Node for Change {
    fn receive(&mut self, ctx: &mut Context, input: &time::Input) -> Option<time::Schedule> {
        let answer = self.0.receive(ctx, input);
        // Two votes are on disk, but only one reply has reached Zero.
        if matches!(self.1, Control::Exaggerate | Control::AnswerEarly)
            && input.to == ZERO
            && input.observed_at.0 == 31
        {
            for d in &mut *ctx.desires {
                if let Desire::Send { to: TWO, message } = d
                    && message["type"] == "heartbeat"
                {
                    assert_eq!(message["prefix_len"], 0);
                    message["prefix_len"] = json!(1);
                }
            }
        }
        let time::Event::Message { from, payload } = &input.event else {
            return answer;
        };
        match self.1 {
            Control::ReplyFirst if input.to == ZERO && payload["type"] == "accept" => {
                ctx.desires.swap(0, 1);
            }
            Control::Gap if payload["type"] == "accept" && payload["slot"] == 0 => {
                // All three save a vote. Only Zero replies, twice.
                let reply = ctx.desires.pop().unwrap();
                assert!(
                    matches!(&reply, Desire::Send { message, .. } if message["type"] == "accepted")
                );
                if input.to == ZERO {
                    ctx.desires.extend([reply.clone(), reply]);
                }
            }
            Control::EarlyChosen if *from == ZERO && payload["type"] == "accepted" => {
                ctx.send(
                    TWO,
                    Chosen {
                        ballot: BALLOT,
                        slot: Slot(0),
                        value: order(1),
                    },
                );
            }
            Control::WrongClaim if input.to == TWO && payload["type"] == "chosen" => {
                let Desire::Commit { entry, .. } = &mut ctx.desires[0] else {
                    unreachable!()
                };
                entry["work"] = json!("rush");
            }
            Control::OldSlot if input.to == TWO && input.observed_at.0 == 44 => {
                let Desire::Send { message, .. } = &mut ctx.desires[0] else {
                    unreachable!()
                };
                assert_eq!(message["type"], "ask");
                message["slot"] = json!(0);
            }
            Control::WrongAnswer if input.to == ZERO && input.observed_at.0 == 45 => {
                let Desire::Send { message, .. } = &mut ctx.desires[0] else {
                    unreachable!()
                };
                assert_eq!(message["type"], "chosen");
                message["slot"] = json!(0);
                message["value"] = order(1);
            }
            Control::HintClaim if input.to == TWO && input.observed_at.0 == 44 => {
                ctx.commit(Slot(1), order(2));
            }
            Control::AnswerEarly if input.to == ZERO && payload["type"] == "ask" => {
                ctx.send(
                    *from,
                    Chosen {
                        ballot: BALLOT,
                        slot: Slot(0),
                        value: order(1),
                    },
                );
            }
            _ => (),
        }
        answer
    }
}

fn factory(
    control: Control,
) -> impl FnMut(&tape::NodeSpec, &[Value]) -> Result<Box<dyn time::Node>> {
    move |spec, records| {
        Ok(Box::new(Change(
            scenarios::timed_factory(spec, records)?,
            control,
        )))
    }
}

fn start(control: Control) -> Result<Simulator> {
    start_with(scenarios::header("come-back-paxos-held")?, control)
}

fn start_with(h: Header, control: Control) -> Result<Simulator> {
    let mut s = Simulator::timed(h, Box::new(std::io::sink()), factory(control))?;
    s.spawn_all()?;
    s.run(26)?;
    Ok(s)
}

fn film(s: &Simulator, control: Control) -> Result<Tape> {
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(
        replay::timed(&t, replay::Mode::Strict, factory(control))?.uncertified_answers,
        0
    );
    Ok(t)
}

#[test]
fn the_vote_must_already_be_on_disk() -> Result<()> {
    let run = |control| {
        let mut s = start(control)?;
        s.client_message(ADA, order(1))?;
        s.run(30)?;
        film(&s, control)
    };
    let good = run(Control::Stock)?;
    let bad = run(Control::ReplyFirst)?;
    assert_eq!(good.projection.timed_inputs, bad.projection.timed_inputs);
    assert_eq!(good.projection.persistent, bad.projection.persistent);
    assert_eq!(read(&good)?.prefix(BALLOT, Incarnation(0))?, [order(1)]);
    let reply = bad
        .rows
        .iter()
        .find(|r| {
            r.what == "result" && r.why == "send" && r.fields["message"]["type"] == "accepted"
        })
        .unwrap();
    assert_eq!(
        read(&bad).err().unwrap(),
        format!("line {}: reply without vote", reply.seq + 1)
    );
    Ok(())
}

#[test]
fn two_letters_from_one_voter_do_not_close_the_gap() -> Result<()> {
    let mut s = start(Control::Gap)?;
    s.client_message(ADA, order(1))?;
    s.client_message(ADA, order(2))?;
    s.run(30)?;
    let t = film(&s, Control::Gap)?;
    let replies: Vec<_> = t
        .rows
        .iter()
        .filter(|r| {
            r.what == "dispatch"
                && r.why == "message"
                && r.fields["message"]["type"] == "accepted"
                && r.fields["message"]["slot"] == 0
        })
        .map(|r| r.get::<NodeId>("from"))
        .collect::<Result<_>>()?;
    assert_eq!(replies, [ZERO, ZERO]);
    let desks = read(&t)?;
    let slots = &desks.active[&ZERO].slots;
    assert_eq!(slots[&Slot(0)].heard.len(), 1);
    assert_eq!(slots[&Slot(1)].heard.len(), 2);
    assert!(desks.prefix(BALLOT, Incarnation(0))?.is_empty());
    Ok(())
}

#[test]
fn a_retry_can_use_a_vote_from_an_earlier_life() -> Result<()> {
    let mut s = start(Control::Stock)?;
    s.crash(TWO)?;
    s.client_message(ADA, order(1))?;
    s.run(27)?;
    // Zero hears itself. Stop One between its Save and reply.
    s.arm_crash(ONE, InputId(s.next_input_id().0 + 1), 1)?;
    s.run(29)?;
    s.recover(ONE)?;
    s.run(37)?;
    let t = film(&s, Control::Stock)?;
    let desks = read(&t)?;
    let v = &desks.active[&ZERO].slots[&Slot(0)].heard[&ONE];
    assert_eq!((v.backing.when, v.backing.life), (28, Incarnation(0)));
    assert_eq!((v.reply_send.when, v.reply_send.life), (36, Incarnation(1)));
    assert_eq!((v.request_send.when, v.dispatch.when), (35, 37));
    let arrived = Tape::read(&tape::encode(&t.rows[..v.dispatch.line as usize - 1]))?;
    assert!(arrived.projection.arrived.contains_key(&v.reply));
    assert!(read(&arrived)?.prefix(BALLOT, Incarnation(0))?.is_empty());
    assert_eq!(desks.prefix(BALLOT, Incarnation(0))?, [order(1)]);
    assert!(desks.prefix(BALLOT, Incarnation(1)).is_err());
    // The owner's own Chosen can land after its restart. Neither
    // that nor two fresh promises count as hearing Accepted again.
    s.crash(ZERO)?;
    s.recover(ZERO)?;
    s.run(48)?;
    let next = Ballot(2, ZERO);
    let ready = read(&film(&s, Control::Stock)?)?;
    assert!(ready.prefix(BALLOT, Incarnation(0)).is_err());
    assert!(ready.prefix(next, Incarnation(1))?.is_empty());
    s.run(50)?;
    let heard = read(&film(&s, Control::Stock)?)?;
    assert_eq!(heard.prefix(next, Incarnation(1))?, [order(1)]);
    Ok(())
}

#[test]
fn even_a_dropped_chosen_needs_a_majority_at_send() -> Result<()> {
    let mut s = start(Control::EarlyChosen)?;
    s.crash(TWO)?;
    s.client_message(ADA, order(1))?;
    s.run(30)?;
    let t = film(&s, Control::EarlyChosen)?;
    // One's deciding reply follows Zero's by a few rows in the same tick.
    let send = t
        .rows
        .iter()
        .find(|r| r.what == "result" && r.why == "send" && r.fields["message"]["type"] == "chosen")
        .unwrap();
    let id = send.get::<MessageId>("message_id")?;
    assert_eq!(t.projection.history[&id].last().unwrap().1, "dropped");
    assert_eq!(
        read(&t).err().unwrap(),
        format!("line {}: no heard majority for this value", send.seq + 1)
    );
    Ok(())
}

#[test]
fn a_refused_claim_still_needs_its_own_evidence() -> Result<()> {
    let mut s = start(Control::WrongClaim)?;
    s.client_message(ADA, order(1))?;
    assert!(s.run(30).is_err());
    let t = film(&s, Control::WrongClaim)?;
    assert_eq!(t.projection.tail(), "refused");
    assert_eq!(
        read(&t).err().unwrap(),
        format!("line {}: claim without decision evidence", t.rows.len())
    );
    Ok(())
}

#[test]
fn the_header_selects_the_heartbeat_even_before_the_first_order() -> Result<()> {
    for (dialect, other) in [
        (cases::ALGORITHM, cases::PULL),
        (cases::PULL, cases::ALGORITHM),
    ] {
        let mut h = scenarios::header("come-back-paxos-held")?;
        for n in &mut h.nodes {
            if h.acceptors.contains(&n.node) {
                n.config["protocol"]["algorithm"] = json!(dialect);
            }
        }
        let s = start_with(h, Control::Stock)?;
        let mut t = film(&s, Control::Stock)?;
        assert!(read(&t)?.prefix(BALLOT, Incarnation(0))?.is_empty());
        // No change to any Send. Neither a mixed room nor switching
        // all three declarations can explain the original pulses.
        for n in 0..3 {
            t.rows[0].fields["nodes"][n]["config"]["protocol"]["algorithm"] = json!(other);
            let mislabeled = Tape::read(&tape::encode(&t.rows))?;
            assert!(read(&mislabeled).is_err());
        }
    }
    Ok(())
}

#[test]
fn the_page_the_question_and_the_answer_are_distinct() -> Result<()> {
    let run = |control, end| {
        let mut s = start(control)?;
        s.client_message(ADA, order(1))?;
        s.run(38)?;
        s.crash(TWO)?;
        s.client_message(ADA, order(2))?;
        s.run(42)?;
        s.recover(TWO)?;
        s.run(end)?;
        film(&s, control)
    };
    let good = run(Control::Stock, 50)?;
    assert_eq!(
        read(&good)?.prefix(BALLOT, Incarnation(0))?,
        [order(1), order(2)]
    );
    // A later exchange repairs both mistakes. The final disks agree.
    for (control, when, reason) in [
        (
            Control::OldSlot,
            44,
            "Ask not for first missing position under this hint",
        ),
        (Control::WrongAnswer, 45, "Chosen does not answer this Ask"),
    ] {
        let bad = run(control, 50)?;
        assert_eq!(good.projection.persistent, bad.projection.persistent);
        let send = bad
            .rows
            .iter()
            .find(|r| r.when == when && r.what == "result" && r.why == "send")
            .unwrap();
        assert_eq!(
            read(&bad).err().unwrap(),
            format!("line {}: {reason}", send.seq + 1)
        );
    }
    let shortcut = run(Control::HintClaim, 44)?;
    assert!(
        read(&shortcut)
            .err()
            .unwrap()
            .ends_with("claim without decision evidence")
    );
    Ok(())
}

#[test]
fn a_long_hint_can_buy_a_question_but_not_an_answer() -> Result<()> {
    let run = |control| {
        let mut s = start(control)?;
        s.crash(TWO)?;
        s.partition(ONE, ZERO, 9)?;
        s.client_message(ADA, order(1))?;
        s.run(30)?;
        s.recover(TWO)?;
        s.run(33)?;
        film(&s, control)
    };
    let hint = run(Control::Exaggerate)?;
    assert!(hint.rows.iter().any(|r| r.when == 33
        && r.what == "dispatch"
        && r.why == "message"
        && r.fields["message"]["type"] == "ask"));
    assert!(read(&hint)?.prefix(BALLOT, Incarnation(0))?.is_empty());
    let premature = run(Control::AnswerEarly)?;
    assert_eq!(hint.projection.persistent, premature.projection.persistent);
    assert!(
        read(&premature)
            .err()
            .unwrap()
            .ends_with("no heard majority for this value")
    );
    Ok(())
}
