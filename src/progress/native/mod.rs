//! Native timed Raft reports. Reuse the host and service tests, not the
//! historical dialect's Tick-era assumptions about election or log entries.
mod read;
mod setup;
mod supplement;
#[cfg(test)]
mod tests;

use super::{Case, Window, Work, authority, conclusion, fulfilled, host, line, work};
use crate::projection::{Projection, Tape};
use crate::raft_time::{
    cases::{self, Cell},
    policy::Profile,
};
use crate::{InputId, NodeId, Result, tape::Header};
use read::Facts;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn contract(c: &Cell, tape: &Tape) -> Case {
    let has_x = c.inherited()
        || c.reset()
        || matches!(
            c.family.as_str(),
            "R.equal" | "R.own-deadline" | "R.one-way"
        );
    Case {
        id: c.id.clone(),
        contract: cases::ALGORITHM,
        s: c.s,
        drain: c.drain,
        members: vec![NodeId(0), NodeId(1), NodeId(2)],
        live: c.live(),
        pause: setup::pause(c, &tape.rows),
        link: 3,
        wake_lateness: 1,
        tail: c.tail,
        acquire_by: c.expect["acquisition"].as_u64().unwrap_or(c.horizon),
        maintain: matches!(c.family.as_str(), "R.one-way" | "R.isolated"),
        max_gap: 5,
        horizon: c.horizon,
        work: has_x.then_some(Work {
            ordinal: 1,
            by: c.expect["knowledge"]
                .get(1)
                .and_then(Value::as_u64)
                .unwrap_or(c.horizon),
        }),
        controls: vec![],
    }
}

// For a diagnostic the common pass simply sees all candidates through
// horizon. Do not report the observation boundary as an acquisition deadline.
// In the idle pair the first real quorum starts the continuity obligation;
// a later suffix, however good, cannot discharge it.
fn acquisition(w: &Window, c: &Cell, f: &Facts) -> (Value, Value) {
    let mut a = authority::judge(w, &f.h);
    let diagnostic = !c.expect["acquisition"].is_number();
    let first = matches!(c.family.as_str(), "R.idle" | "R.omit-heartbeat");
    let candidates = a["candidates"].as_array_mut().unwrap();
    candidates.sort_by_key(|v| v["epoch"]["quorum"]["line"].as_u64());
    let mut picked = None;
    for cand in candidates {
        let included = cand["by_deadline"] == true;
        if diagnostic {
            cand.as_object_mut().unwrap().remove("by_deadline");
            cand["in_scope"] = json!(included);
        }
        if included && picked.is_none() && (first || cand["sustained"] == true) {
            picked = Some((cand["epoch"].clone(), cand["sustained"] == true));
        }
    }
    if diagnostic {
        let obj = a.as_object_mut().unwrap();
        obj.remove("by");
        obj.remove("deadline_line");
        let any = obj.remove("timely_quorum").unwrap();
        obj.insert("quorum_in_scope".into(), any);
        if a["reason"] == "no_timely_quorum" {
            a["reason"] = json!("no_quorum_in_scope");
        }
    }
    if first {
        a["obligation"] = json!("first_eligible_continuity");
        a["first_quorum"] = json!(picked.as_ref().map(|(e, _)| &e["quorum"]));
        if w.boundary(c.horizon).is_some() && matches!(picked, Some((_, false))) {
            a["observation"] = json!("missed");
            a["reason"] = json!("first_authority_not_sustained");
        }
    }
    (a, picked.map_or(Value::Null, |(e, _)| e))
}

fn inherited(w: &Window, c: &Cell, f: &Facts, winner: &Value, k: &mut Value) {
    // The named sites have fixed (different) knowledge deadlines. Even
    // losing service later must not erase an observed Commit.
    let owner = c.script["owner"].as_i64().map(|n| NodeId(n as i32));
    let id = winner["quorum"]["input"].as_u64().map(InputId);
    let noop = id
        .or_else(|| {
            f.h.elections
                .iter()
                .filter_map(|e| e.quorum.as_ref())
                .filter(|q| q.line > w.marker as u64)
                .min_by_key(|q| q.line)
                .map(|q| q.input)
        })
        .and_then(|i| f.noops.get(&i));
    let mut met = true;
    let mut targets = vec![];
    for &n in &w.case.live {
        let by = c.expect["knowledge"]
            .get(usize::from(Some(n) != owner))
            .and_then(Value::as_u64)
            .unwrap_or(c.horizon);
        let life = w.opening.incarnations.get(&n);
        let learned = |input: Option<InputId>| {
            f.h.learned
                .iter()
                .find(|l| l.node == n && Some(&l.life) == life && Some(l.entry.client) == input)
        };
        let x = learned(k["client"].as_u64().map(InputId));
        let leadership = learned(noop.map(|p| p.client));
        let proof = |l: &super::history::Learned| {
            json!({"line":l.line,"when":l.at,"slot":l.entry.slot,"term":l.entry.term,
            "input":f.backs[&l.line],"on_time":l.at<=by,"before_open":l.line<w.marker as u64})
        };
        targets.push(
            json!({"node":n,"life":life,"by":by,"deadline_line":w.boundary(by),
            "command":x.map(proof),"leadership_noop":leadership.map(proof)}),
        );
        met &= x.is_some_and(|l| l.at <= by && l.line > w.marker as u64)
            && leadership.is_some_and(|l| l.at <= by && l.line > w.marker as u64);
    }
    k["targets"] = json!(targets);
    k["leadership_noop"] = json!(noop);
    k["observation"] = json!(if met {
        "met"
    } else if w.boundary(c.horizon).is_some() {
        "missed"
    } else {
        "incomplete"
    });
    k.as_object_mut().unwrap().remove("by");
    k.as_object_mut().unwrap().remove("deadline_line");
}

fn trace(w: &Window, c: &Cell, f: &Facts, winner: &Value) -> Value {
    let mut faults = f.faults.clone();
    let mut attempts = BTreeMap::<NodeId, Vec<u64>>::new();
    let mut real = BTreeMap::<NodeId, Vec<u64>>::new();
    for e in &f.h.elections {
        if e.self_vote > w.marker as u64 {
            real.entry(e.owner).or_default().push(e.self_vote);
        }
    }
    for p in &f.polls {
        if p.line > w.marker as u64 && p.at <= w.case.acquire_by {
            attempts.entry(p.owner).or_default().push(p.line);
        }
        if p.peers.len() != 2 && w.boundary(p.at).is_some() {
            faults.push(json!({"line":p.line,"reason":"incomplete advisory fanout"}));
        }
    }
    for grant in &f.h.unbacked_grants {
        faults.push(json!({"unbacked_grant":grant}));
    }
    let mut corrections = vec![];
    for e in &f.h.elections {
        let Some(q) = &e.quorum else { continue };
        if w.boundary(q.at).is_none() {
            continue;
        }
        let noop = f.noops.get(&q.input);
        if noop.is_some() == (c.profile() == Profile::OmitNoop) {
            faults.push(json!({"line":q.line,"reason":"unexpected leadership Noop count"}));
        }
        let first =
            f.h.sends
                .values()
                .filter(|s| s.input == q.input && s.serving == Some(e.term))
                .collect::<Vec<_>>();
        if first.len() != 2
            || first[0].to == first[1].to
            || first.iter().any(|s| {
                noop.is_some_and(|p| {
                    s.line < p.save || !s.placements.iter().any(|v| v.client == q.input)
                })
            })
        {
            faults.push(json!({"line":q.line,"reason":"first replication does not carry the required prefix"}));
        }
        if q.line > w.marker as u64 && c.inherited() {
            for &n in &w.case.live {
                if n == e.owner {
                    continue;
                }
                let mut low = None;
                for s in f.h.sends.values().filter(|s| {
                    s.from == e.owner && s.life == e.life && s.serving == Some(e.term) && s.to == n
                }) {
                    let index = w.rows[s.line as usize - 1].fields["message"]["prev"]["index"]
                        .as_i64()
                        .unwrap();
                    if let Some(last) = low
                        && index < last
                    {
                        corrections.push(json!({"line":s.line,"from":last,"to":index}));
                        if last - index != 1 {
                            faults
                                .push(json!({"reason":"skipped prefix correction","line":s.line}));
                        }
                    }
                    low = Some(low.map_or(index, |i: i64| i.min(index)));
                }
            }
        }
    }
    if c.inherited() && w.boundary(w.case.acquire_by).is_some() {
        let u = NodeId(c.script["owner"].as_i64().unwrap() as i32);
        let count = attempts.get(&u).map_or(0, Vec::len);
        if winner["owner"] != u.0 {
            faults.push(json!({"reason":"named owner","expected":u,"observed":winner["owner"]}));
        }
        if count == 0
            || count as u64 > c.script["max_prevote_rounds"].as_u64().unwrap()
            || real.get(&u).map_or(0, Vec::len) != 1
            || real.keys().any(|&n| n != u)
        {
            faults.push(json!({"reason":"campaign budget","owner":u,"rounds":count}));
        }
        if u == NodeId(2)
            && attempts.get(&NodeId(0)).map_or(0, Vec::len) as u64 > (w.case.acquire_by - c.t0) / 16
        {
            faults.push(json!({"reason":"stale preliminary budget"}));
        }
        if corrections.len() as u64 > c.script["m"].as_u64().unwrap() {
            faults.push(json!({"reason":"prefix correction budget"}));
        }
    }
    let mut terms = BTreeMap::<u64, Vec<NodeId>>::new();
    for e in &f.h.elections {
        if e.self_vote > w.marker as u64 {
            terms.entry(e.term).or_default().push(e.owner);
        }
    }
    terms.retain(|_, nodes| nodes.len() > 1);
    json!({"failures":faults,"split_terms":terms,"rounds":f.polls,"ignored_positive_replies":f.ignored,
        "real_election_support":f.support,"round_lines_by_deadline":attempts,"real_self_votes":real,
        "prefix_corrections":corrections,"winner":winner["owner"],"at":winner["quorum"]["at"]})
}

fn verdict(c: &Cell, r: &Value) -> &'static str {
    if r["interval"]["observation_complete"] != true {
        return "not_established";
    }
    if r["setup"]["status"] != "established" {
        return "setup_not_reached";
    }
    if r["trace"]["failures"] != json!([]) {
        return "trace_miss";
    }
    if c.expect["supplement"] == true {
        return if r["supplement"]["verified"] == true {
            "supplement_verified"
        } else {
            "supplement_miss"
        };
    }
    let a = &r["acquisition"];
    let k = &r["knowledge"];
    let t = &r["trace"];
    let p = &r["premises"];
    if c.expect["premise"] == "failed-link" {
        return if p["failures"]
            .as_array()
            .is_some_and(|v| v.iter().any(|x| x["kind"] == "directed_link"))
            && a["conclusion"] == "no_conclusion"
        {
            "failed_link"
        } else {
            "missing_link_failure"
        };
    }
    if p["status"] != "established" {
        return "unexpected_premise";
    }
    let won = a["conclusion"] == "satisfied";
    match c.family.as_str() {
        "R.old-reset" | "R.reset-only" | "R.equal" => {
            if won {
                "elected"
            } else {
                "stalled"
            }
        }
        "R.own-deadline" => {
            if won && t["winner"] == 1 && t["at"].as_u64().is_some_and(|at| at <= 86) {
                "rank_hit"
            } else {
                "rank_miss"
            }
        }
        "R.omit-heartbeat"
            if a["conclusion"] == "violated"
                && !a["first_quorum"].is_null()
                && r["open_work"]["status"] == "none" =>
        {
            "service_violated"
        }
        "R.noop-omitted-stale" | "R.noop-omitted-pair"
            if won
                && k["conclusion"] == "violated"
                && r["open_work"]["unknown"] == json!(c.live()) =>
        {
            "knowledge_violated"
        }
        "R.idle" if won && t["winner"] == 0 && r["open_work"]["status"] == "none" => "stable_idle",
        _ if c.inherited()
            && c.profile() == Profile::Frozen
            && won
            && k["conclusion"] == "satisfied"
            && r["open_work"]["status"] == "none" =>
        {
            "satisfied"
        }
        _ => "outcome_miss",
    }
}

pub(super) fn examine(tape: &Tape, h: &Header) -> Result<Value> {
    let c = cases::cell(&h.scenario)?;
    let mut expected = cases::header(&c.id)?;
    expected.implementation = h.implementation.clone();
    if &expected != h {
        return Err("header differs from frozen Raft case".into());
    }
    let mut report = json!({"version":"raft-time-progress/1","source_sha256":tape.sha256,"line_numbers":"one-based",
        "case":c,"case_sha256":c.digest(),"profile":c.profile(),"strict_replay":"separate","verdict":"not_established"});
    report["scope"] = json!(if c.expect["supplement"] == true {
        "supplement"
    } else {
        "matrix"
    });
    let Some(marker) = tape.projection.interval else {
        for part in ["setup", "premises", "open_work"] {
            report[part] = json!({"status":"not_established"});
        }
        for part in ["acquisition", "knowledge"] {
            report[part] = json!({"observation":"incomplete","conclusion":"not_established"});
        }
        return Ok(report);
    };
    let opening = &tape.rows[marker - 1];
    if opening.when != c.s || opening.fields["case_sha256"] != c.digest() {
        return Err("wrong Raft marker or declaration".into());
    }
    let case = contract(c, tape);
    let end = c.horizon + c.tail;
    let n = tape.rows.partition_point(|r| r.when <= end);
    let last = &tape.rows[n - 1];
    let complete = n < tape.rows.len()
        || (last.when == end && last.what == "finalize" && last.fields["reason"] == "horizon");
    let w = Window {
        case: &case,
        marker,
        rows: &tape.rows[..n],
        opening: Projection::from_rows(&tape.rows[..marker - 1])?,
        complete,
        next_advance: tape.rows.get(n).map(line),
    };
    report["interval"] = json!({"marker":marker,"drain_by":c.t0,"outcomes_through":c.horizon,
        "host_through":end,"host_boundary":w.boundary(end),"observation_complete":complete});
    let premises = host::measure(&w)?;
    let f = read::read(&w, c);
    let setup = setup::inspect(tape, &w, c, &f)?;
    let (mut acquisition, winner) = acquisition(&w, c, &f);
    let trace = trace(&w, c, &f, &winner);
    let client = w.outcome().iter().find(|r| r.what == "external");
    let (mut knowledge, open) = work::judge(&w, &f.h, client)?;
    if c.inherited() {
        inherited(&w, c, &f, &winner, &mut knowledge);
    } else if c.expect["knowledge"].is_null() {
        knowledge["observation"] = json!("not_requested");
    }
    let stop = w
        .rows
        .iter()
        .find(|r| r.what == "result" && r.fields["outcome"] == "refused");
    if let Some(r) = stop {
        report["stop"] = json!({"line":line(r),"reason":r.fields["reason"],"effect":r.why,"node":r.fields["node"]});
    }
    for part in [&mut acquisition, &mut knowledge] {
        part["conclusion"] = json!(conclusion(
            premises["status"].as_str().unwrap(),
            setup["status"].as_str().unwrap(),
            part["observation"].as_str().unwrap(),
            stop.is_some(),
            !f.faults.is_empty()
        ));
    }
    report["setup"] = setup;
    report["premises"] = premises;
    report["acquisition"] = acquisition;
    report["knowledge"] = knowledge;
    report["open_work"] = open;
    report["trace"] = trace;
    if c.expect["supplement"] == true {
        supplement::check(&w, c, &f, &mut report);
    }
    report["verdict"] = json!(if stop.is_some() {
        "stopped_by_inhabitant"
    } else {
        verdict(c, &report)
    });
    Ok(report)
}
