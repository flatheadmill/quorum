//! Input-driven reexecution. Never calls the live scheduler or storage adapter.
use crate::projection::{Projection, Tape};
use crate::tape::{Implementation, NodeSpec, has_lives};
use crate::{Desire, InputId, Node, NodeId, Process, Result, time};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Strict,
    Diagnostic,
}
#[derive(Debug, Serialize)]
pub struct Report {
    pub source_sha256: String,
    pub mode: String,
    pub replay_implementation: Implementation,
    pub completed_answers: usize,
    pub dispatched_inputs: usize,
    pub uncertified_answers: usize,
    pub admitted_results: usize,
    pub tail: String,
}
pub fn replay(
    tape: &Tape,
    mode: Mode,
    mut factory: impl FnMut(&NodeSpec, &[Value]) -> Result<Box<dyn Node>>,
) -> Result<Report> {
    run(tape, mode, false, |spec, records| {
        factory(spec, records).map(Process::Legacy)
    })
}

pub fn timed(
    tape: &Tape,
    mode: Mode,
    mut factory: impl FnMut(&NodeSpec, &[Value]) -> Result<Box<dyn time::Node>>,
) -> Result<Report> {
    run(tape, mode, true, |spec, records| {
        factory(spec, records).map(Process::Timed)
    })
}

struct Answer {
    id: InputId,
    desires: Vec<Desire>,
    schedule: Option<time::Schedule>,
}

fn run(
    tape: &Tape,
    mode: Mode,
    timed: bool,
    mut factory: impl FnMut(&NodeSpec, &[Value]) -> Result<Process>,
) -> Result<Report> {
    let header = tape
        .projection
        .header
        .as_ref()
        .ok_or("cannot replay a prefix without a header")?;
    if (header.schema == time::SCHEMA) != timed {
        return Err("replay factory does not match input contract".into());
    }
    let implementation = Implementation::current();
    if mode == Mode::Strict && header.implementation != implementation {
        return Err("strict replay requires the recorded implementation identity; diagnostic mode may compare changed code".into());
    }
    let mut nodes: BTreeMap<NodeId, Process> = BTreeMap::new();
    let mut answer: Option<Answer> = None;
    let mut projected = Projection::default();
    let mut completed = 0;
    let mut dispatched = 0;
    for row in &tape.rows {
        match row.what.as_str() {
            "spawn" => {
                let id: NodeId = row.get("node")?;
                let spec = header
                    .nodes
                    .iter()
                    .find(|s| s.node == id)
                    .ok_or("spawn is not configured")?;
                let node = factory(spec, &[])?;
                nodes.insert(id, node);
            }
            "crash" => {
                nodes
                    .remove(&row.get::<NodeId>("node")?)
                    .ok_or("crash without live replay inhabitant")?;
            }
            "recover" => {
                if !has_lives(header.schema) {
                    return Err("retained-state recovery is historical only".into());
                }
                let id: NodeId = row.get("node")?;
                let spec = header
                    .nodes
                    .iter()
                    .find(|spec| spec.node == id)
                    .ok_or("recovery is not configured")?;
                let records = projected
                    .persistent
                    .get(&id)
                    .ok_or("recovery without local storage")?;
                let constructed = factory(spec, records);
                match (row.get::<String>("outcome")?.as_str(), constructed) {
                    ("fulfilled", Ok(node)) => {
                        if nodes.insert(id, node).is_some() {
                            return Err("recovery replaced a live replay process".into());
                        }
                    }
                    ("failed", Err(error))
                        if row.get::<Option<String>>("reason")?.as_ref() == Some(&error) => {}
                    _ => return Err("reconstruction diverges from the recorded outcome".into()),
                }
            }
            "dispatch" => {
                let node = nodes
                    .get_mut(&row.get::<NodeId>("to")?)
                    .ok_or("dispatch without inhabitant")?;
                let (desires, schedule) = node.answer(row)?;
                answer = Some(Answer {
                    id: row.get("input_id")?,
                    desires,
                    schedule,
                });
                dispatched += 1;
            }
            "close" => {
                let id: InputId = row.get("input_id")?;
                let Answer {
                    id: actual_id,
                    desires: actual,
                    schedule,
                } = answer.take().ok_or("close without replayed answer")?;
                let expected: Vec<Desire> = tape.projection.answers[&id]
                    .desires
                    .iter()
                    .map(|(_, d)| d.clone())
                    .collect();
                if actual_id != id || actual != expected {
                    let first = actual
                        .iter()
                        .zip(&expected)
                        .position(|(a, b)| a != b)
                        .unwrap_or(actual.len().min(expected.len()));
                    return Err(format!(
                        "line {}: protocol divergence at input {}, desire {}: expected {:?}, got {:?}; stopped before this answer's effects ({} earlier results)",
                        row.seq + 1,
                        id.0,
                        first,
                        expected.get(first),
                        actual.get(first),
                        projected.effects
                    ));
                }
                let publication = tape.projection.answers[&id].schedule.map(|(_, s)| s);
                if schedule != publication {
                    return Err(format!(
                        "line {}: protocol divergence at input {}, schedule: expected {:?}, got {:?}; stopped before this answer's effects ({} earlier results)",
                        row.seq + 1,
                        id.0,
                        publication,
                        schedule,
                        projected.effects
                    ));
                }
                completed += 1;
            }
            _ => {}
        }
        // Projection uses the captured delay and outcomes. No RNG is constructed,
        // no inputs are rescheduled, and no live effects can escape this function.
        projected.apply(row)?;
    }
    Ok(Report {
        source_sha256: tape.sha256.clone(),
        mode: if mode == Mode::Strict {
            "strict"
        } else {
            "diagnostic"
        }
        .into(),
        replay_implementation: implementation,
        completed_answers: completed,
        dispatched_inputs: dispatched,
        uncertified_answers: dispatched - completed,
        admitted_results: projected.effects,
        tail: projected.tail().into(),
    })
}
