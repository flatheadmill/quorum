//! Bounded tape judgments. Native and historical Raft have separate dialects;
//! neither a simulator nor a protocol state snapshot enters a judgment.
mod authority;
mod fixtures;
mod history;
mod host;
mod native;
mod paxos;
mod work;

use crate::projection::{Projection, Tape};
use crate::tape::{self, Event};
use crate::{NodeId, Result};
pub use fixtures::NAMES;
pub(crate) use fixtures::{capture, construct, header};
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Serialize)]
struct Work {
    ordinal: usize, // global external admission, one-based, not value rank
    by: u64,
}
#[derive(Serialize)]
struct Case {
    id: String,
    contract: &'static str,
    s: u64,
    drain: u64,
    members: Vec<NodeId>,
    live: Vec<NodeId>,
    pause: Option<(NodeId, u64, u64)>,
    link: u64,
    wake_lateness: u64,
    tail: u64,
    acquire_by: u64,
    maintain: bool,
    max_gap: u64,
    horizon: u64,
    work: Option<Work>,
    controls: Vec<(u64, fixtures::Control)>,
}
impl Case {
    fn digest(&self) -> String {
        tape::hash(&serde_json::to_vec(self).expect("serializable declaration"))
    }
}

struct Window<'a> {
    case: &'a Case,
    rows: &'a [Event],
    marker: usize, // one-based
    opening: Projection,
    complete: bool,
    next_advance: Option<u64>,
}
impl Window<'_> {
    fn outcome(&self) -> &[Event] {
        &self.rows[..self.rows.partition_point(|r| r.when <= self.case.horizon)]
    }
    fn boundary(&self, t: u64) -> Option<u64> {
        let n = self.rows.partition_point(|r| r.when <= t);
        if let Some(r) = self.rows.get(n) {
            return Some(line(r));
        }
        if t == self.case.horizon + self.case.tail && self.next_advance.is_some() {
            return self.next_advance;
        }
        let last = self.rows.last()?;
        (last.what == "finalize" && last.when == t && last.fields["reason"] == "horizon")
            .then(|| line(last))
    }
}
// Check every bench decision, in order. A client is identified only by a
// matching ordinal in this prefix, not by searching for its value later.
fn setup<'a>(w: &Window<'a>) -> (Value, Option<&'a Event>) {
    let mut lines = Vec::new();
    let mut ordinal = 0;
    let mut client = None;
    for row in w.rows {
        let control = match fixtures::Control::read(row) {
            Ok(None) => continue,
            Ok(Some(c)) => c,
            Err(reason) => {
                return (
                    json!({"status":"setup_not_reached","line":line(row),"reason":reason}),
                    client,
                );
            }
        };
        let expected = w.case.controls.get(lines.len());
        if !expected.is_some_and(|(t, c)| *t == row.when && *c == control) {
            return (
                json!({"status":"setup_not_reached","line":line(row),"expected":expected,"actual":control}),
                client,
            );
        }
        lines.push(line(row));
        if row.what == "external" {
            ordinal += 1;
            if w.case.work.as_ref().is_some_and(|x| x.ordinal == ordinal) {
                client = Some(row);
            }
        }
    }
    if let Some((at, missing)) = w.case.controls.get(lines.len()) {
        let boundary = w.boundary(*at);
        return (
            json!({"status":if boundary.is_some(){"setup_not_reached"}else{"not_established"},
            "expected":missing,"by":at,"line":boundary}),
            client,
        );
    }
    (
        json!({"status":"established","marker":w.marker,"control_lines":lines,"client_line":client.map(line)}),
        client,
    )
}
fn line(r: &Event) -> u64 {
    r.seq + 1
}
fn fulfilled(r: &Event, why: &str) -> bool {
    r.what == "result" && r.why == why && r.fields["outcome"] == "fulfilled"
}

fn conclusion(
    premise: &str,
    setup: &str,
    observation: &str,
    stopped: bool,
    invalid: bool,
) -> &'static str {
    if premise == "failed" {
        return "no_conclusion";
    }
    if observation == "not_requested" {
        return "not_requested";
    }
    if stopped {
        return "stopped_by_inhabitant";
    }
    if invalid {
        return "invalid_evidence";
    }
    if observation == "already_known" {
        return "not_requested";
    }
    // A mismatched script cannot claim success. It also cannot turn
    // a witnessed miss on a functioning host into an environmental excuse.
    match (premise, setup, observation) {
        ("established", "established", "met") => "satisfied",
        ("established", _, "missed") => "violated",
        _ => "not_established",
    }
}

/// Read facts, never infer success from the scenario name. Strict replay is
/// a separate custody check; in particular it does not prove any outcome.
pub fn examine(tape: &Tape) -> Result<Value> {
    let h = tape
        .projection
        .header
        .as_ref()
        .ok_or("progress requires a header")?;
    if h.schema != crate::time::SCHEMA {
        return Err("progress requires schema 3".into());
    }
    if h.scenario.starts_with("P.")
        || h.nodes
            .iter()
            .any(|s| s.algorithm == crate::paxos_time::cases::ALGORITHM)
    {
        return paxos::examine(tape, h);
    }
    if h.scenario.starts_with("R.")
        || h.nodes
            .iter()
            .any(|s| s.algorithm == crate::raft_time::cases::ALGORITHM)
    {
        return native::examine(tape, h);
    }
    let case = fixtures::declaration(&h.scenario)?;
    let mut expected = fixtures::header(&h.scenario)?;
    expected.implementation = h.implementation.clone();
    if &expected != h {
        return Err("configuration differs from declared case".into());
    }
    let digest = case.digest();
    let mut report = json!({"version":"quorum-progress/2","scope":"diagnostic_only","strict_replay":"separate",
        "source_sha256":tape.sha256,"line_numbers":"one-based","case":case,"case_sha256":digest});
    let Some(marker) = tape.projection.interval else {
        report["setup"] =
            json!({"status":"not_established","reason":"no opening marker","line":tape.rows.len()});
        report["premises"] = json!({"status":"not_established"});
        report["open_work"] = json!({"status":"not_established"});
        for name in ["acquisition", "knowledge"] {
            report[name] = json!({"observation":"incomplete","conclusion":"not_established"});
        }
        return Ok(report);
    };
    let opening = &tape.rows[marker - 1];
    if opening.when != case.s || opening.fields["case_sha256"] != digest {
        return Err(format!(
            "line {marker}: interval does not match the declared boundary"
        ));
    }
    let end = case.horizon + case.tail;
    let n = tape.rows.partition_point(|r| r.when <= end);
    let last = &tape.rows[n - 1];
    let complete = n < tape.rows.len()
        || (last.what == "finalize" && last.when == end && last.fields["reason"] == "horizon");
    let mut w = Window {
        case: &case,
        rows: &tape.rows[..n],
        opening: Projection::from_rows(&tape.rows[..marker - 1])?,
        marker,
        complete,
        next_advance: tape.rows.get(n).map(line),
    };
    report["interval"] = json!({"marker":marker,"drain_by":case.s+case.drain,"outcomes_through":case.horizon,
        "host_through":end,"last_line":n,"host_boundary":w.boundary(end),"observation_complete":complete});
    let premises = host::measure(&w)?;
    let (mut setup, client) = setup(&w);
    let mut stopped = false;
    if let Some(r) = w
        .rows
        .iter()
        .find(|r| r.what == "result" && r.fields["outcome"] == "refused")
    {
        let node = r.get::<NodeId>("node")?;
        stopped = line(r) > marker as u64 && r.when <= case.horizon && case.live.contains(&node);
        report["stop"] = json!({"status":if stopped{"stopped_by_inhabitant"}else{"refused"},
            "line":line(r),"when":r.when,"node":node,"effect":r.why,
            "reason":r.fields["reason"],"parent_input_id":r.fields["parent_input_id"]});
    }
    let (history, invalid) = history::read(&w);
    if let Some((i, ref reason)) = invalid {
        report["protocol_error"] = json!({"line":i+1,"reason":reason,"readable_through_line":i});
        w.rows = &w.rows[..i];
        w.complete = false;
        w.next_advance = None;
    }
    let mut acquisition = authority::judge(&w, &history);
    let (mut knowledge, open) = work::judge(
        &w,
        &history,
        client.filter(|r| line(r) <= w.rows.len() as u64),
    )?;
    if let Some(targets) = knowledge["unknown_at_open"].as_array() {
        setup["work"] = json!({"status":if w.rows.len()<marker{"not_established"}
            else if targets.is_empty(){"setup_not_reached"}else{"established"},
            "unknown_at_open":targets,"marker":marker});
    }
    let p = premises["status"].as_str().unwrap();
    let s = setup["status"].as_str().unwrap();
    for part in [&mut acquisition, &mut knowledge] {
        part["conclusion"] = json!(conclusion(
            p,
            s,
            part["observation"].as_str().unwrap(),
            stopped,
            invalid.is_some()
        ));
    }
    report["unattributed_replies"] = json!(history.unattributed_replies);
    report["setup"] = setup;
    report["premises"] = premises;
    report["acquisition"] = acquisition;
    report["knowledge"] = knowledge;
    report["open_work"] = open;
    Ok(report)
}
