//! Literal inhabitant for host custody, not an election or timeout policy.
//! The host cannot tell which of the two private duties a Wake will service.
use crate::tape::{Header, NodeSpec, WorldConfig};
use crate::time::{self, Event, Input, LocalTime, Node, Schedule, Start};
use crate::{Context, NodeId, Result, Simulator};
use serde_json::{Value, json};
use std::io::Write;

pub(crate) fn header(scenario: &str) -> Header {
    let mut h = Header::new(
        scenario,
        7,
        WorldConfig {
            base_latency: 1,
            jitter: u64::from(scenario == "wake-cuts"),
            tick_interval: 0,
            deadlock_threshold: 0,
        },
        (0..2)
            .map(|id| NodeSpec {
                node: NodeId(id),
                algorithm: "wake-custody".into(),
                config: Value::Null,
            })
            .collect(),
        vec![],
    );
    h.schema = time::SCHEMA;
    h
}

pub(crate) fn capture(scenario: &str, output: Box<dyn Write>) -> Result<Simulator> {
    let mut sim = Simulator::timed(header(scenario), output, crate::scenarios::timed_factory)?;
    if scenario == "wake-cuts" {
        return cuts(sim);
    }
    let owner = NodeId(0);
    let peer = NodeId(1);
    sim.spawn_with(
        owner,
        Start {
            offset: 1000,
            cut: None,
        },
    )?;
    sim.spawn_with(
        peer,
        Start {
            offset: 1019,
            cut: None,
        },
    )?;
    sim.run(1)?;
    sim.client_message(owner, "replace")?;
    sim.run(2)?;
    sim.client_message(owner, "clear")?;
    sim.client_message(owner, "both")?;
    sim.run(5)?;
    sim.pause(owner)?;
    sim.run(7)?;
    sim.resume(owner)?;
    sim.run(8)?; // late: service both once, then due at 12 and 14
    sim.run(11)?;
    sim.client_message(peer, "noise")?;
    sim.client_message(peer, "contact")?;
    sim.run(12)?; // message turns replace the due registration with 14
    sim.run(13)?;
    sim.pause(owner)?;
    sim.client_message(peer, "noise")?;
    sim.run(15)?;
    sim.crash(owner)?;
    sim.recover_with(
        owner,
        Start {
            offset: 7,
            cut: None,
        },
    )?;
    sim.run(20)?;
    sim.finalize("horizon")?;
    Ok(sim)
}

fn cuts(mut sim: Simulator) -> Result<Simulator> {
    let owner = NodeId(0);
    let peer = NodeId(1);
    sim.spawn_with(
        owner,
        Start {
            offset: 100,
            cut: None,
        },
    )?;
    sim.spawn_with(
        peer,
        Start {
            offset: 300,
            cut: None,
        },
    )?;
    sim.run(1)?;
    sim.pause(owner)?;
    sim.partition(peer, owner, 3)?;
    sim.client_message(peer, "contact")?;
    sim.client_message(peer, "noise")?;
    sim.run(5)?;
    // Both messages are ready. The first changes a deadline but its answer
    // is cut before publication; the second now meets a crashed recipient.
    sim.resume(owner)?;
    sim.arm_crash(owner, sim.next_input_id(), 0)?;
    sim.step()?;
    sim.recover_with(
        owner,
        Start {
            offset: 7,
            cut: None,
        },
    )?;
    sim.pause(owner)?;
    sim.client_message(peer, "contact")?;
    sim.run(9)?;
    sim.crash(owner)?;
    sim.step()?; // the envelope held by the pause drops at 10

    // This Start's Save and Schedule both fulfill. Only the Save survives.
    sim.recover_with(
        owner,
        Start {
            offset: 50,
            cut: Some(2),
        },
    )?;
    sim.recover(owner)?;
    sim.client_message(peer, "arm")?;
    sim.run(16)?; // both wake at 14, in node order
    sim.client_message(peer, "retire")?;
    sim.crash(peer)?;
    if sim.recover(peer).err().as_deref() != Some("fixture peer retired") {
        return Err("expected the retired peer to refuse reconstruction".into());
    }
    if sim.client_message(owner, "non-future").is_ok()
        || sim.check_projection()?.stopped.as_deref() != Some("non_future_deadline")
    {
        return Err("expected a refused scheduling result".into());
    }
    sim.finalize("refused")?;
    Ok(sim)
}

struct Duties {
    starts: u64,
    first: Option<LocalTime>,
    second: Option<LocalTime>,
}

pub(crate) fn construct(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn Node>> {
    if spec.node == NodeId(1) && records == [json!("retired")] {
        return Err("fixture peer retired".into());
    }
    if !spec.config.is_null()
        || !matches!(spec.node, NodeId(0 | 1))
        || (spec.node == NodeId(1) && !records.is_empty())
    {
        return Err("invalid wake fixture configuration".into());
    }
    for (i, record) in records.iter().enumerate() {
        if *record != json!({"start":i+1}) {
            return Err("invalid wake fixture record".into());
        }
    }
    Ok(Box::new(Duties {
        starts: records.len() as u64,
        first: None,
        second: None,
    }))
}

impl Duties {
    fn earliest(&self) -> Option<LocalTime> {
        self.first.into_iter().chain(self.second).min()
    }
}

impl Node for Duties {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let now = input.observed_at;
        let after = |period| LocalTime(now.0.checked_add(period).expect("fixture time exhausted"));
        let old = self.earliest();
        match &input.event {
            Event::Start if input.to == NodeId(0) => {
                ctx.save(json!({"start":self.starts + 1}));
                self.first = Some(after(4));
            }
            Event::Start => (),
            Event::Wake => {
                if self.first.is_some_and(|at| at <= now) {
                    ctx.send(NodeId(1), "first");
                    self.first = Some(after(4));
                }
                if self.second.is_some_and(|at| at <= now) {
                    ctx.send(NodeId(1), "second");
                    self.second = Some(after(6));
                }
            }
            Event::Message {
                from: NodeId(1),
                payload,
            } if payload == "contact" => {
                self.first = Some(after(4));
            }
            Event::Message { .. } => (),
            Event::Client(value) if value == "arm" => self.first = Some(after(4)),
            Event::Client(value) if input.to == NodeId(1) && value == "retire" => {
                ctx.save("retired")
            }
            Event::Client(payload) if input.to == NodeId(1) => ctx.send(NodeId(0), payload),
            Event::Client(value) => match value.as_str() {
                Some("replace") => self.first = Some(after(5)),
                Some("non-future") => {
                    return Some(Schedule {
                        deadline: Some(now),
                    });
                }
                Some("clear") => {
                    self.first = None;
                    self.second = None;
                }
                Some("both") => {
                    self.first = Some(after(4));
                    self.second = Some(after(6));
                }
                _ => (),
            },
        }
        let deadline = self.earliest();
        if deadline == old || deadline.is_some_and(|at| at <= now) {
            return None;
        }
        Some(Schedule { deadline })
    }
}
