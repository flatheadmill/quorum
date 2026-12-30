//! One recorded-time endpoint. Each run owns one life, including
//! the journal and the *first* handoff to anything that can outlive it.
//! On dispatch we distinguish a scripted message from a frame received
//! on a bound connection. The driver doesn't interpret either body.
//! Every message dispatch names its source: "scripted" without an
//! origin, or "frame" with the envelope's EffectId as origin. A copy
//! keeps its origin, not the local input number of a past dispatch.
//!
//! In endpoint/2 the journal IS the storage. A desire, even in a
//! closed answer, is only a plan. Admitting a Save appends its record
//! as the attempt itself. A whole, validated attempt in a surviving
//! prefix therefore supplies that record on restart. A Send crosses
//! into somebody else's custody: the same attempt could survive with
//! or without the letter leaving. Both attempts stay open without results.
//!
//! A Save result says the writer heard its sync succeed. A Send result
//! says the attempt's sync succeeded and the outlet accepted the frame,
//! not that a peer saw it. Commit records a local claim only: its result
//! requires neither a barrier nor a published page.
//!
//! We trust one writer, the file barrier and an intact append-only
//! prefix from this implementation. We reject a torn line; we cannot
//! detect rollback to a shorter valid prefix. Process loss or an error
//! injected *instead* of sync isn't a device failure or a power cut.
mod live;
mod read;
mod rows;
#[cfg(test)]
mod tests;

use crate::{
    Desire, Incarnation, InputId, NodeId, Process, Result, scenarios,
    tape::{self, Effect, Event, NodeSpec},
    time,
};
pub use live::{Service, run_live};
pub use read::{Report, check};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EffectId {
    pub run: String,
    pub node: NodeId,
    pub incarnation: Incarnation,
    pub input_id: InputId,
    pub index: usize,
}

/// One JSONL envelope on the outlet. The id belongs to transport,
/// not to the message exposed to a receiving inhabitant.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frame {
    pub id: EffectId,
    pub to: NodeId,
    pub message: Value,
}

/// The host supplies the local input number and clock. For a received
/// letter it also names the peer bound to the connection, independently
/// of the frame. Only the frame supplies the body and the attempt id.
#[derive(Debug, Clone, PartialEq)]
pub enum Turn {
    Scripted(time::Input),
    Received {
        input_id: InputId,
        observed_at: time::LocalTime,
        peer: NodeId,
        frame: Frame,
    },
}

impl EffectId {
    fn check_sender(&self, run: &str, peer: NodeId) -> Result<()> {
        if self.run != run {
            return Err("frame from another run".into());
        }
        if self.node != peer {
            return Err("frame from another peer".into());
        }
        Ok(())
    }
}

impl Turn {
    fn unpack(self, run: &str) -> Result<(time::Input, Option<EffectId>)> {
        match self {
            Self::Scripted(input) => Ok((input, None)),
            Self::Received {
                input_id,
                observed_at,
                peer,
                frame,
            } => {
                frame.id.check_sender(run, peer)?;
                let input = time::Input {
                    input_id,
                    observed_at,
                    to: frame.to,
                    event: time::Event::Message {
                        from: peer,
                        payload: frame.message,
                    },
                };
                Ok((input, Some(frame.id)))
            }
        }
    }
}

fn write_line(out: &mut impl Write, row: &impl Serialize) -> Result<()> {
    let mut bytes = serde_json::to_vec(row).map_err(|e| e.to_string())?;
    bytes.push(b'\n');
    out.write_all(&bytes)
        .and_then(|_| out.flush())
        .map_err(|e| e.to_string())
}

/// Provision explicitly. Reopening must never create a replacement for
/// a lost file under the same identity.
pub fn create(path: &Path, run: &str, spec: &NodeSpec) -> Result<()> {
    if run.is_empty() {
        return Err("missing run name".into());
    }
    scenarios::timed_factory(spec, &[])?;
    let mut file = File::create_new(path).map_err(|e| e.to_string())?;
    file.try_lock().map_err(|e| e.to_string())?;
    write_line(&mut file, &rows::header(run, spec))?;
    file.sync_all().map_err(|e| e.to_string())
}

struct Journal {
    file: File,
    next: u64,
}

impl Journal {
    fn append(&mut self, mut row: Event) -> Result<()> {
        row.seq = self.next;
        write_line(&mut self.file, &row)?;
        self.next += 1;
        Ok(())
    }
}

/// Run a life with only scripted inputs.
pub fn run(
    path: &Path,
    run: &str,
    spec: &NodeSpec,
    inputs: &[time::Input],
    out: impl Write,
    before_sync: impl FnMut(&EffectId, &Desire) -> io::Result<()>,
) -> Result<()> {
    let turns = inputs.iter().cloned().map(Turn::Scripted);
    batch(path, run, spec, turns, out, before_sync)
}

/// Start a fresh life with a Start and strictly increasing local IDs.
/// The journal records a received frame's identity at dispatch, not
/// arrival. We trust the host to keep each frame intact and bind its
/// peer. Local replay can't vouch for a remote attempt.
///
/// The host must provide the only way out. A Write cannot tell us
/// whether the host kept a second handle. No continuation is returned,
/// even on a partial write. A fault hook may *prevent* a sync;
/// it cannot substitute its own claim of success for the file barrier.
pub fn run_turns(
    path: &Path,
    run: &str,
    spec: &NodeSpec,
    turns: &[Turn],
    out: impl Write,
    before_sync: impl FnMut(&EffectId, &Desire) -> io::Result<()>,
) -> Result<()> {
    batch(path, run, spec, turns.iter().cloned(), out, before_sync)
}

fn batch(
    path: &Path,
    run: &str,
    spec: &NodeSpec,
    turns: impl Iterator<Item = Turn>,
    mut out: impl Write,
    mut before_sync: impl FnMut(&EffectId, &Desire) -> io::Result<()>,
) -> Result<()> {
    let mut life = Life::open(path, run, spec)?;
    let mut inputs = Vec::new();
    let mut high = life.high_water;
    let mut previous = None;
    for turn in turns {
        let (input, origin) = turn.unpack(run)?;
        rows::validate_input(&input, spec.node, high, previous)?;
        high = Some(input.input_id);
        previous = Some(input.observed_at);
        inputs.push((input, origin));
    }
    if inputs.is_empty() {
        return Err("need a Start".into());
    }

    for (input, origin) in &inputs {
        life.dispatch(input, origin.as_ref(), None, &mut out, &mut before_sync)?;
    }
    Ok(())
}

// Neither driver exposes a handle that could continue after a failed drain.
struct Life {
    run: String,
    incarnation: Incarnation,
    high_water: Option<InputId>,
    journal: Journal,
    process: Process,
}

impl Life {
    fn open(path: &Path, run: &str, spec: &NodeSpec) -> Result<Self> {
        let mut file = File::options()
            .read(true)
            .append(true)
            .open(path)
            .map_err(|e| e.to_string())?;
        file.try_lock().map_err(|e| e.to_string())?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
        let history = tape::decode(&bytes)?;
        if history.first() != Some(&rows::header(run, spec)) {
            return Err("wrong endpoint, run or implementation".into());
        }
        let report = read::drain(&history)?;
        // Our barrier, not a recovery-time assertion that our predecessor's
        // sync returned. Never resume that process's drain.
        file.sync_all().map_err(|e| e.to_string())?;
        read::replay(&history, spec)?;
        Ok(Self {
            run: run.to_owned(),
            incarnation: rows::successor(report.incarnation)?,
            high_water: report.high_water,
            journal: Journal {
                file,
                next: history.len() as u64,
            },
            process: Process::Timed(scenarios::timed_factory(spec, &report.saves)?),
        })
    }

    fn dispatch(
        &mut self,
        input: &time::Input,
        origin: Option<&EffectId>,
        registration: Option<&mut time::Schedule>,
        out: &mut impl Write,
        before_sync: &mut impl FnMut(&EffectId, &Desire) -> io::Result<()>,
    ) -> Result<()> {
        let life = self.incarnation;
        let journal = &mut self.journal;
        let dispatch = rows::dispatch(input, life, origin, registration.is_some());
        journal.append(dispatch.clone())?;
        self.high_water = Some(input.input_id);
        let (desires, timer) = self.process.answer(&dispatch)?;
        let mut answer = Vec::new();
        for effect in desires
            .into_iter()
            .map(Effect::Protocol)
            .chain(timer.map(Effect::Schedule))
        {
            let index = answer.len();
            let row = rows::want(input, life, index, journal.next, &effect);
            journal.append(row.clone())?;
            answer.push((row, effect));
        }
        journal.append(rows::close(input, life, answer.len()))?;

        for (index, (want, effect)) in answer.into_iter().enumerate() {
            let desire = match effect {
                Effect::Protocol(desire) => desire,
                // Always last. Only the live driver owns a registration.
                Effect::Schedule(schedule) => {
                    if let Some(slot) = registration {
                        journal.append(rows::attempt(&want))?;
                        if schedule.deadline.is_some_and(|at| at <= input.observed_at) {
                            return Err("non-future deadline".into());
                        }
                        *slot = schedule;
                        journal.append(rows::result(&want))?;
                    }
                    break;
                }
            };
            let id = EffectId {
                run: self.run.clone(),
                node: input.to,
                incarnation: life,
                input_id: input.input_id,
                index,
            };
            journal.append(rows::attempt(&want))?;
            // Each Save has its own barrier. Every Send needs another,
            // even one with no preceding Save. Commit is a local claim.
            if matches!(desire, Desire::Save { .. } | Desire::Send { .. }) {
                before_sync(&id, &desire)
                    .and_then(|_| journal.file.sync_all())
                    .map_err(|e| format!("sync {id:?}: {e}"))?;
            }
            if let Desire::Send { to, message } = desire {
                write_line(out, &Frame { id, to, message })?;
            }
            journal.append(rows::result(&want))?;
        }
        Ok(())
    }
}
