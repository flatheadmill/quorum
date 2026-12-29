use quorum::multi_paxos::propose;
use quorum::projection::Tape;
use quorum::replay::{self, Mode};
use quorum::tape::{self, NodeSpec};
use quorum::{
    Context, Desire, Input, InputId, Node, NodeId, Result, Simulator, Slot, replacement_paxos,
    scenarios,
};
use serde_json::{Value as V, json};
use std::io;

pub const OLD: &str = "predecessor-only";
pub const NEW: &str = "successor-only";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Return {
    Early,
    Third,
    Late,
    NoCustomer,
    // Both acceptors suffer the cut in this family. 0 stays down through tick 5.
    Four { three_saved: bool, three_late: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Play {
    Serve,
    Commit,
    Reuse,
    Wait,
}

// Only the counterfactuals have a stage double. No clock, oracle or room
// number goes into it. The same player move applies to the entire family.
struct Player {
    node: Box<dyn Node>,
    play: Play,
    held: Vec<Desire>,
}

fn emit(ctx: &mut Context, desires: Vec<Desire>) {
    for d in desires {
        match d {
            Desire::Send { to, message } => ctx.send(to, message),
            Desire::Save { record } => ctx.save(record),
            Desire::Commit { slot, entry } => ctx.commit(slot, entry),
        }
    }
}

impl Node for Player {
    fn receive(&mut self, ctx: &mut Context, input: &Input) {
        let mut ds = vec![];
        self.node
            .receive(&mut Context::new(ctx.node_id, &mut ds), input);
        if let Input::Message { envelope: e, .. } = input
            && e.payload["type"] == "promise"
            && e.payload["ballot"] == json!([3, 0])
        {
            if !self.held.is_empty() && e.from == NodeId(3) {
                assert!(ds.is_empty());
                return emit(ctx, std::mem::take(&mut self.held));
            }
            if !ds.is_empty() {
                assert_eq!(e.from, NodeId(2));
                assert_eq!(ds.len(), 6);
                match self.play {
                    Play::Commit => ctx.commit(Slot(0), OLD),
                    Play::Reuse => {
                        for i in 1..=3 {
                            ctx.send(
                                NodeId(i),
                                json!({"type":"accept","slot":0,"ballot":[3,0],"value":NEW}),
                            );
                        }
                    }
                    Play::Wait => self.held = ds,
                    Play::Serve => unreachable!(),
                }
                return;
            }
        }
        emit(ctx, ds);
    }
}

fn factory(play: Play) -> impl FnMut(&NodeSpec, &[V]) -> Result<Box<dyn Node>> {
    move |spec, saves| {
        let node = scenarios::factory(spec, saves)?;
        if play != Play::Serve && spec.node == NodeId(0) && !saves.is_empty() {
            Ok(Box::new(Player {
                node,
                play,
                held: vec![],
            }) as Box<dyn Node>)
        } else {
            Ok(node)
        }
    }
}

fn until(sim: &mut Simulator, h: u64) -> Result<()> {
    assert!(sim.run(h)?);
    Ok(())
}

// Each stop is declared before the run. The world, not the node, picks
// which results survive. k=0,1 straddle the acceptance, never a Send.
pub fn run(second: bool, when: Return, play: Play) -> Result<Tape> {
    run_with_mail(second, when, play, None)
}

// With a specified order, postpone 3's response to 0 past the later
// proposer's inquiry and deliver 0's outgoing Accepts one voter per tick.
pub(super) fn run_with_mail(
    second: bool,
    when: Return,
    play: Play,
    order: Option<[i32; 3]>,
) -> Result<Tape> {
    use Return::*;
    if order.is_some() {
        assert!(
            matches!(
                when,
                Four {
                    three_late: false,
                    ..
                }
            ) && play == Play::Serve
        );
    }
    let mut h = replacement_paxos::header("paxos-volatile-ready")?;
    h.scenario = format!("resume-{play:?}");
    let mut sim = Simulator::new(h, Box::new(io::sink()), factory(play))?;
    sim.spawn_all()?;
    sim.crash(NodeId(4))?;
    sim.crash(NodeId(5))?;
    until(&mut sim, 3)?;
    let a = NodeId(0);
    let b = NodeId(2);
    let c = NodeId(3);
    let wide = matches!(when, Four { .. });
    if wide {
        sim.partition(a, c, 2)?;
    }
    sim.arm_crash(a, sim.next_input_id(), if wide { 3 } else { 2 })?;
    sim.client_message(a, propose(json!(OLD)))?;
    if !wide {
        sim.recover(a)?;
        if when != NoCustomer {
            sim.client_message(a, propose(json!(NEW)))?;
        }
    }
    // Old Accept to 1 then 2. One armed cut per step.
    sim.arm_crash(b, InputId(sim.next_input_id().0 + 1), usize::from(second))?;
    until(&mut sim, 4)?;
    assert!(sim.live_incarnation(b).is_none());
    let freeze = if let Four {
        three_saved,
        three_late,
    } = when
    {
        // Older Accept to 3 arrives before 1's reply to dead 0.
        sim.arm_crash(c, sim.next_input_id(), usize::from(three_saved))?;
        until(&mut sim, 5)?;
        sim.recover(a)?;
        sim.recover(b)?;
        sim.client_message(a, propose(json!(NEW)))?;
        if !three_late {
            sim.recover(c)?;
        }
        until(&mut sim, 7)?;
        if order.is_some() {
            // Already sent. Keep the old Promise in the mail until tick 16.
            sim.partition(c, a, 9)?;
        }
        if three_late {
            sim.recover(c)?;
        }
        8
    } else {
        if matches!(when, Late | NoCustomer) {
            until(&mut sim, 5)?;
        }
        sim.recover(b)?;
        if when == Third {
            sim.partition(b, a, 3)?;
        }
        6
    };
    until(&mut sim, freeze)?;
    if let Some(order) = order {
        for (i, voter) in order.into_iter().enumerate().skip(1) {
            sim.partition(a, NodeId(voter), 1 + i as u64)?;
        }
    }
    let mut refused = false;
    match play {
        Play::Serve => {
            // A different proposer asks about the same slot after normal service.
            until(&mut sim, freeze + 4)?;
            sim.recover(NodeId(5))?;
            until(&mut sim, freeze + if order.is_some() { 8 } else { 7 })?;
        }
        Play::Wait => until(&mut sim, freeze + 7)?,
        Play::Reuse => {
            sim.crash(a)?;
            until(&mut sim, freeze + 2)?;
        }
        Play::Commit => {
            sim.crash(a)?;
            // 5 asks 2 and 3 first, without hearing from 1.
            sim.partition(NodeId(1), NodeId(5), 100)?;
            sim.recover(NodeId(5))?;
            sim.client_message(NodeId(5), propose(json!(NEW)))?;
            match sim.run(freeze + 6) {
                Ok(true) => (),
                Ok(false) => return Err("stopped unexpectedly".into()),
                Err(reason) => {
                    assert_eq!(reason, "split_brain: node 5 slot claim refused");
                    refused = true;
                }
            }
        }
    }
    if !refused {
        sim.finalize("horizon")?;
    }
    sim.check_projection()?;
    let t = Tape::read(&tape::encode(sim.rows()))?;
    let r = replay::replay(&t, Mode::Strict, factory(play))?;
    assert_eq!(r.uncertified_answers, 0);
    if play != Play::Serve {
        assert!(replay::replay(&t, Mode::Strict, scenarios::factory).is_err());
    }
    Ok(t)
}
