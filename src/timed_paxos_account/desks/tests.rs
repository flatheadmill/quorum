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
}

struct Change(Box<dyn time::Node>, Control);
impl time::Node for Change {
    fn receive(&mut self, ctx: &mut Context, input: &time::Input) -> Option<time::Schedule> {
        let answer = self.0.receive(ctx, input);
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
    let h = scenarios::header("come-back-paxos-held")?;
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
