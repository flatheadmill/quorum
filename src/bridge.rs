//! Carry the historical policies over recorded time. The controllers know
//! neither the adapter's answers nor the other world's message stream.
pub mod cases;
mod compare;
pub use compare::{Report, compare};

use crate::projection::Tape;
use crate::tape::{self, Header, NodeSpec};
use crate::time::{self, Event, LocalTime, Schedule};
use crate::{
    Context, DesireId, Envelope, Input, InputId, MessageId, Node, Result, Simulator,
    replacement_paxos, replacement_raft, scenarios,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Legacy {
    inner: NodeSpec,
    interval: u64,
    // Provenance only. Recorded time never installs the old deadlock rule.
    deadlock_threshold: u64,
}

pub(crate) fn lift(mut header: Header) -> Result<Header> {
    if header.schema != 2 {
        return Err("bridge requires a schema-2 source".into());
    }
    header.schema = time::SCHEMA;
    let interval = std::mem::take(&mut header.world.tick_interval);
    let deadlock_threshold = std::mem::take(&mut header.world.deadlock_threshold);
    for spec in &mut header.nodes {
        let config = Legacy {
            inner: spec.clone(),
            interval,
            deadlock_threshold,
        };
        spec.algorithm = "legacy-tick".into();
        spec.config = serde_json::to_value(config).map_err(|e| e.to_string())?;
    }
    Ok(header)
}

struct Adapter {
    node: Box<dyn Node>,
    interval: u64,
}

pub(crate) fn construct(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn time::Node>> {
    let legacy: Legacy = serde_json::from_value(spec.config.clone()).map_err(|e| e.to_string())?;
    if spec.node != legacy.inner.node {
        return Err("legacy node identity differs".into());
    }
    Ok(Box::new(Adapter {
        node: scenarios::factory(&legacy.inner, records)?,
        interval: legacy.interval,
    }))
}

impl time::Node for Adapter {
    fn receive(&mut self, ctx: &mut Context, input: &time::Input) -> Option<Schedule> {
        let (input_id, to) = (input.input_id, input.to);
        match &input.event {
            Event::Start => (),
            Event::Wake => self.node.receive(ctx, &Input::Tick { input_id, to }),
            Event::Client(payload) => {
                self.node.receive(
                    ctx,
                    &Input::Client {
                        input_id,
                        to,
                        payload: payload.clone(),
                    },
                );
                return None;
            }
            Event::Message { from, payload } => {
                // The old three inhabitants read from and payload only. Do
                // not reach back into the tape to fill the historical frame.
                let envelope = Envelope {
                    from: *from,
                    to,
                    payload: payload.clone(),
                    message_id: MessageId(u64::MAX),
                    parent_desire_id: DesireId(u64::MAX),
                    send_tick: u64::MAX,
                    deliver_tick: u64::MAX,
                };
                self.node
                    .receive(ctx, &Input::Message { input_id, envelope });
                return None;
            }
        }
        // Bridge runs use zero offsets. Recovery, even on a boundary,
        // schedules strictly after the last completed step.
        let now = input.observed_at.0;
        let remainder = now.checked_rem(self.interval)?;
        let next = now.checked_add(self.interval - remainder)?;
        Some(Schedule {
            deadline: Some(LocalTime(next)),
        })
    }
}

pub struct Pair {
    pub old: Vec<u8>,
    pub timed: Vec<u8>,
    pub report: Report,
}

/// A sweep target is always an input of the *old uncut baseline*. Starts
/// must not enter that inventory, or shift the branch to a different turn.
pub fn capture(name: &str, cut: Option<(InputId, usize)>) -> Result<Pair> {
    let extra = cases::NAMES.contains(&name);
    let header = if extra {
        cases::header(name)?
    } else {
        scenarios::header(name)?
    };
    let timed = lift(header.clone())?;
    let target = if let Some((input, count)) = cut {
        if !matches!(name, "raft-cut-sweep" | "paxos-cut-sweep") {
            return Err("only a cut sweep accepts a baseline input".into());
        }
        let baseline = capture(name, None)?;
        let old = Tape::read(&baseline.old)?;
        let answer = old
            .projection
            .answers
            .get(&input)
            .ok_or("no such baseline answer")?;
        if count > answer.desires.len() {
            return Err("cut exceeds old answer".into());
        }
        Some((answer.node, input, baseline.report.input(input)?, count))
    } else {
        None
    };

    let run = |sim, timed: bool| -> Result<Vec<u8>> {
        let sim = if let Some((node, a, b, count)) = target {
            let arm = Some((node, if timed { b } else { a }, count));
            if name == "raft-cut-sweep" {
                replacement_raft::sweep(sim, arm)?
            } else {
                replacement_paxos::sweep(sim, arm)?
            }
        } else if extra {
            cases::play(name, sim)?
        } else {
            scenarios::play(name, sim)?
        };
        sim.check_projection()?;
        Ok(tape::encode(sim.rows()))
    };
    let old = run(
        Simulator::new(header, Box::new(io::sink()), scenarios::factory)?,
        false,
    )?;
    let timed = run(
        Simulator::timed(timed, Box::new(io::sink()), scenarios::timed_factory)?,
        true,
    )?;
    let report = compare(&old, &timed)?;
    Ok(Pair { old, timed, report })
}
