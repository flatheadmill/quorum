//! Lockstep comparison of two complete, replay-certified histories.
//! Ids are minted consecutively. The only possible gaps are Starts and
//! Schedule desires. Neither mints a message, so MessageId maps to itself.
use crate::projection::{Account, Projection, Tape, TimeAccount};
use crate::replay::{self, Mode};
use crate::tape::Event;
use crate::time::{self, Clock, LocalTime, Schedule};
use crate::{CrashArm, DesireId, InputId, Result, scenarios};
use serde::Serialize;
use serde_json::json;
use std::collections::BTreeMap;

#[derive(Serialize)]
pub struct Report {
    pub scenario: String,
    pub old: replay::Report,
    pub timed: replay::Report,
    /// At each zero-based old id, the new id. Lines themselves are one-based.
    pub inputs: Vec<InputId>,
    pub desires: Vec<DesireId>,
    pub messages: usize,
    pub lines: Vec<u64>,
    pub starts: Vec<InputId>,
    pub schedules: Vec<DesireId>,
    pub cuts: Vec<(CrashArm, CrashArm)>,
}

/// Independent of the adapter's remainder calculation. The controlled
/// scripts must have a representable next boundary, even at the horizon.
fn next(now: u64, period: u64) -> Result<Option<LocalTime>> {
    if period == 0 {
        return Ok(None);
    }
    (now / period)
        .checked_add(1)
        .and_then(|n| n.checked_mul(period))
        .map(|n| Some(LocalTime(n)))
        .ok_or("legacy boundary overflow".into())
}

impl Report {
    pub fn input(&self, id: InputId) -> Result<InputId> {
        self.inputs
            .get(id.0 as usize)
            .copied()
            .ok_or_else(|| format!("unpaired input {}", id.0))
    }
    fn desire(&self, id: DesireId) -> Result<DesireId> {
        self.desires
            .get(id.0 as usize)
            .copied()
            .ok_or_else(|| format!("unpaired desire {}", id.0))
    }

    // Projection proves immediate first Start, ownership, closed batches,
    // result order, and retirement. Check what the generic grammar cannot:
    // *which* turns publish and precisely which future boundary they request.
    fn index(&mut self, tape: &Tape, period: u64) -> Result<()> {
        let p = &tape.projection;
        let mut prefix = Projection::default();
        for row in &tape.rows {
            if row.what == "advance" {
                let due = next(prefix.tick, period)?;
                if prefix.clocks.values().any(|c| c.registration != due) {
                    return Err(format!(
                        "line {}: wrong registration before advance",
                        row.seq + 1
                    ));
                }
            }
            prefix.apply(row)?;
            match row.what.as_str() {
                "pause" | "resume" => return Err("pause is outside the legacy bridge".into()),
                "dispatch" => {
                    let id = row.get("input_id")?;
                    let answer = &p.answers[&id];
                    let start = row.why == "start";
                    let wake = row.why == "wake";
                    if start && !answer.desires.is_empty() {
                        return Err(format!("line {}: Start ran the protocol", row.seq + 1));
                    }
                    if wake && (period == 0 || !row.when.is_multiple_of(period)) {
                        return Err(format!("line {}: misaligned Wake", row.seq + 1));
                    }
                    let expected = if start || wake {
                        next(row.when, period)?.map(|t| Schedule { deadline: Some(t) })
                    } else {
                        None
                    };
                    if answer.schedule.map(|(_, s)| s) != expected {
                        return Err(format!(
                            "line {}: incorrect {} publication",
                            row.seq + 1,
                            row.why
                        ));
                    }
                    if start {
                        self.starts.push(id);
                        continue;
                    }
                    // Client ids have already been allocated at admission.
                    if row.why != "client" {
                        self.inputs.push(id);
                    }
                }
                "external" => self.inputs.push(row.get("input_id")?),
                "close"
                    if matches!(
                        p.timed_inputs[&row.get("input_id")?].event,
                        time::Event::Start
                    ) =>
                {
                    continue;
                }
                "desire" if row.why == "schedule" => {
                    self.schedules.push(row.get("desire_id")?);
                    continue;
                }
                "desire" => self.desires.push(row.get("desire_id")?),
                "attempt" if row.why == "schedule" => continue,
                "result" if row.why == "schedule" => {
                    if row.fields["outcome"] != "fulfilled" {
                        return Err("refused legacy publication".into());
                    }
                    continue;
                }
                _ => (),
            }
            self.lines.push(row.seq + 1);
        }
        Ok(())
    }

    fn terminal(&self, old: &Projection, period: u64) -> Result<Account> {
        let mut a = old.account();
        if a.crash_arm.is_some() {
            return Err("unfired cut at finalization".into());
        }
        // None of the three historical inhabitants issues Commit on Tick.
        // Do not infer a hypothetical refused publication suffix.
        if a.active_input
            .is_some_and(|id| matches!(old.inputs[&id], crate::Input::Tick { .. }))
        {
            return Err("refused Tick is outside the legacy bridge".into());
        }
        a.active_input = a.active_input.map(|id| self.input(id)).transpose()?;
        for id in &mut a.unreached_desires {
            *id = self.desire(*id)?;
        }
        // A refused message can end the run before the frozen Ticks.
        // Their counterparts are registered but not yet selected.
        let mut clocks = BTreeMap::new();
        for (&node, &down) in &old.nodes {
            if down {
                continue;
            }
            let registration = if a.due_ticks.contains(&node) {
                Some(LocalTime(old.tick))
            } else {
                next(old.tick, period)?
            };
            clocks.insert(
                node,
                Clock {
                    incarnation: old.incarnations[&node],
                    offset: 0,
                    paused: false,
                    registration,
                },
            );
        }
        a.due_ticks.clear();
        a.time = Some(TimeAccount {
            clocks,
            awaiting_start: None,
            due_wakes: vec![],
        });
        Ok(a)
    }

    /// Translate only typed witness fields. Message, record, config and
    /// application entry values are never searched for numbers resembling ids.
    fn paired(
        &mut self,
        row: &Event,
        new: &Event,
        old: &Projection,
        timed: &Projection,
        period: u64,
    ) -> Result<()> {
        let mut expected = row.clone();
        expected.seq = new.seq;
        let fields = &mut expected.fields;
        for key in ["input_id", "parent_input_id"] {
            if fields.get(key).is_some_and(|v| !v.is_null()) {
                fields[key] = json!(self.input(row.get(key)?)?);
            }
        }
        for key in ["desire_id", "parent_desire_id"] {
            if fields.contains_key(key) {
                fields[key] = json!(self.desire(row.get(key)?)?);
            }
        }
        match row.what.as_str() {
            "spawn" | "recover" => {
                let ok = row.what == "spawn" || fields["outcome"] == "fulfilled";
                fields.insert("offset".into(), json!(ok.then_some(0)));
            }
            "dispatch" => {
                fields.insert("observed_at".into(), json!(row.when));
                if row.why == "tick" {
                    expected.why = "wake".into();
                }
            }
            "close" if matches!(old.inputs[&row.get("input_id")?], crate::Input::Tick { .. }) => {
                fields["count"] = json!(row.get::<usize>("count")? + 1);
            }
            "crash" => {
                if let Some(cut) = row.get::<Option<CrashArm>>("cut")? {
                    let mapped = CrashArm {
                        input_id: self.input(cut.input_id)?,
                        ..cut
                    };
                    fields["cut"] = json!(mapped);
                    let mut abandoned = row
                        .get::<Vec<DesireId>>("abandoned_desires")?
                        .into_iter()
                        .map(|d| self.desire(d))
                        .collect::<Result<Vec<_>>>()?;
                    if matches!(old.inputs[&cut.input_id], crate::Input::Tick { .. }) {
                        // Even a full old cut ends the life *before* Schedule.
                        let schedule = timed
                            .answers
                            .get(&mapped.input_id)
                            .and_then(|a| a.schedule)
                            .ok_or("cut Wake lacks a publication")?
                            .0;
                        abandoned.push(schedule);
                        fields["input_id"] = json!(mapped.input_id);
                    }
                    fields["abandoned_desires"] = json!(abandoned);
                    self.cuts.push((cut, mapped));
                }
            }
            "finalize" => fields["account"] = json!(self.terminal(old, period)?),
            "deadlock" => return Err("historical deadlock is outside the bridge".into()),
            _ => (),
        }
        if &expected != new {
            return Err(format!(
                "bridge mismatch: old line {} {}/{} vs timed line {} {}/{}",
                row.seq + 1,
                row.what,
                row.why,
                new.seq + 1,
                new.what,
                new.why
            ));
        }
        Ok(())
    }
}

pub fn compare(old: &[u8], timed: &[u8]) -> Result<Report> {
    let old = Tape::read(old)?;
    let timed = Tape::read(timed)?;
    let a = replay::replay(&old, Mode::Strict, scenarios::factory)?;
    let b = replay::timed(&timed, Mode::Strict, scenarios::timed_factory)?;
    for (t, r) in [(&old, &a), (&timed, &b)] {
        if !t.projection.finalized
            || r.uncertified_answers != 0
            || !matches!(
                t.rows
                    .last()
                    .and_then(|e| e.fields.get("reason"))
                    .and_then(|v| v.as_str()),
                Some("horizon" | "refused")
            )
        {
            return Err("bridge requires complete finalized answers".into());
        }
    }
    let h = old.projection.header.as_ref().ok_or("missing old header")?;
    if timed.projection.header.as_ref() != Some(&super::lift(h.clone())?) {
        return Err("bridge header mismatch".into());
    }
    let period = h.world.tick_interval;
    let mut report = Report {
        scenario: h.scenario.clone(),
        old: a,
        timed: b,
        inputs: vec![],
        desires: vec![],
        messages: old.projection.history.len(),
        lines: vec![],
        starts: vec![],
        schedules: vec![],
        cuts: vec![],
    };
    report.index(&timed, period)?;
    // Both sequences must be exhausted; every retained row compares in
    // full, including send ancestry, classifications, delays and drops.
    for (i, row) in old.rows.iter().enumerate().skip(1) {
        let line = *report
            .lines
            .get(i)
            .ok_or_else(|| format!("old line {} has no counterpart", i + 1))?;
        report.paired(
            row,
            &timed.rows[line as usize - 1],
            &old.projection,
            &timed.projection,
            period,
        )?;
    }
    if report.lines.len() != old.rows.len() {
        return Err("extra timed protocol rows".into());
    }
    Ok(report)
}
