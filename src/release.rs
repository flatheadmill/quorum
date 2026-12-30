//! One recorded-time endpoint. A call to run owns one life, including
//! the journal and the *first* handoff to anything that can outlive it.
//! Peers and clocks are scripted. The driver doesn't interpret messages.
//!
//! In endpoint/1 the journal IS the storage. A desire, even in a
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
mod read;
mod rows;
#[cfg(test)]
mod tests;

use crate::{
    Desire, Incarnation, InputId, NodeId, Process, Result, scenarios,
    tape::{self, Effect, Event, NodeSpec},
    time,
};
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

/// Start a fresh life with a Start and strictly increasing scripted IDs.
/// The host must provide the only way out. A Write cannot tell us
/// whether the host kept a second handle. No continuation is returned,
/// even on a partial write. A fault hook may *prevent* a sync;
/// it cannot substitute its own claim of success for the file barrier.
pub fn run(
    path: &Path,
    run: &str,
    spec: &NodeSpec,
    inputs: &[time::Input],
    mut out: impl Write,
    mut before_sync: impl FnMut(&EffectId, &Desire) -> io::Result<()>,
) -> Result<()> {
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
    let life = rows::successor(report.incarnation)?;
    if inputs.is_empty() {
        return Err("need a Start".into());
    }
    let mut high = report.high_water;
    let mut previous = None;
    for input in inputs {
        rows::validate_input(input, spec.node, high, previous)?;
        high = Some(input.input_id);
        previous = Some(input.observed_at);
    }

    // Our barrier, not a recovery-time assertion that our predecessor's
    // sync returned. Never resume that process's drain.
    file.sync_all().map_err(|e| e.to_string())?;
    read::replay(&history, spec)?;
    let mut process = Process::Timed(scenarios::timed_factory(spec, &report.saves)?);
    let mut journal = Journal {
        file,
        next: history.len() as u64,
    };
    for input in inputs {
        let dispatch = rows::dispatch(input, life);
        journal.append(dispatch.clone())?;
        let (desires, timer) = process.answer(&dispatch)?;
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
            // A requested timer is part of the closed answer. This
            // driver has no timer service to arm.
            let Effect::Protocol(desire) = effect else {
                continue;
            };
            let id = EffectId {
                run: run.to_owned(),
                node: spec.node,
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
                write_line(&mut out, &Frame { id, to, message })?;
            }
            journal.append(rows::result(&want))?;
        }
    }
    Ok(())
}
