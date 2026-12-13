//! Check the literal script and the prefix facts a bound spends. Nothing
//! after t0 selects the opening, membership, deadline or owner.
use super::{Cell, Facts, Window, line};
use crate::{InputId, NodeId, Result, projection::Tape, tape::Event};
use serde_json::{Value, json};

fn control(r: &Event) -> Option<Value> {
    let n = r.fields.get("node");
    Some(match r.what.as_str() {
        "spawn" | "recover" if r.fields["offset"] == 0 => json!([r.when, r.what, n]),
        "crash" => json!([r.when, r.what, n, r.fields["cut"]["completed_results"]]),
        "arm_crash" => json!([r.when, r.what, n, r.fields["completed_results"]]),
        "pause" | "resume" => json!([r.when, r.what, n]),
        "external" => json!([r.when, r.what, r.fields["to"], r.fields["message"]]),
        "partition" => json!([
            r.when,
            r.what,
            r.fields["from"],
            r.fields["to"],
            r.fields["until"]
        ]),
        "interval" => json!([r.when, r.what]),
        "spawn" | "recover" => json!([r.when, r.what, n, "unexpected construction"]),
        _ => return None,
    })
}
fn expected(c: &Cell, pause: Option<(NodeId, u64, u64)>) -> Vec<Value> {
    let mut a = vec![
        json!([0, "spawn", 0]),
        json!([0, "spawn", 1]),
        json!([0, "spawn", 2]),
    ];
    match c.family.as_str() {
        "R.grants" => a.push(json!([0, "crash", 1, null])),
        "R.high-term" => {
            a.push(json!([0, "crash", 1, null]));
            for i in 1..=9 {
                let at = i * 18;
                a.extend([
                    json!([at - 1, "arm_crash", 0, 2]),
                    json!([at, "crash", 0, 2]),
                    json!([at, "crash", 2, null]),
                    json!([at, "recover", if i == 9 { 1 } else { 0 }]),
                    json!([at, "recover", 2]),
                ]);
            }
        }
        "R.old-reset" | "R.reset-only" => a.extend([
            json!([0, "crash", 0, null]),
            json!([40, "external", 1, "x"]),
            json!([50, "crash", 1, null]),
            json!([c.s, "recover", 0]),
        ]),
        "R.equal" | "R.own-deadline" => a.extend([
            json!([30, "external", 0, "x"]),
            json!([40, "crash", 0, null]),
        ]),
        "R.stale" | "R.noop-omitted-stale" => a.push(json!([0, "crash", 0, null])),
        _ => (),
    }
    if c.inherited() {
        let at = c.script["crash"].as_u64().unwrap();
        let old = if c.script["owner"] == 2 { 1 } else { 0 };
        if c.script["mode"] == "clean1" {
            a.extend([
                json!([at - 1, "external", old, "x"]),
                json!([at, "crash", old, null]),
            ]);
        } else {
            a.extend([
                json!([at, "arm_crash", old, 3]),
                json!([at, "external", old, "x"]),
                json!([at, "crash", old, 3]),
            ]);
        }
        if old == 1 {
            a.push(json!([c.s, "recover", 0]));
        }
    }
    a.push(json!([c.s, "interval"]));
    match c.family.as_str() {
        "R.grants" => a.extend([
            json!([0, "partition", 2, 0, 34]),
            json!([17, "crash", 0, null]),
            json!([17, "recover", 0]),
        ]),
        "R.entries" => a.extend([
            json!([30, "external", 0, null]),
            json!([30, "external", 0, ["noop"]]),
            json!([30,"external",0,{"type":"noop"}]),
            json!([45, "crash", 2, null]),
            json!([45, "recover", 2]),
        ]),
        "R.one-way" => a.extend([
            json!([30, "partition", 1, 0, 1030]),
            json!([30, "partition", 2, 0, 1030]),
            json!([30, "external", 0, "x"]),
        ]),
        "R.isolated" => a.push(json!([30, "partition", 0, 2, 1030])),
        _ => (),
    }
    if let Some((node, start, end)) = pause {
        a.extend([json!([start, "pause", node]), json!([end, "resume", node])]);
    }
    a
}

pub(super) fn pause(c: &Cell, rows: &[Event]) -> Option<(NodeId, u64, u64)> {
    let n = c.pause()?;
    let reg = rows
        .iter()
        .rev()
        .find(|r| r.when <= c.t0 && super::fulfilled(r, "schedule") && r.fields["node"] == n.0)?;
    let due = reg.fields["deadline"].as_u64().filter(|d| *d > c.t0)?;
    Some((n, due - 1, due))
}

pub(super) fn inspect(tape: &Tape, w: &Window, c: &Cell, f: &Facts) -> Result<Value> {
    let actual = w
        .rows
        .iter()
        .filter_map(|r| control(r).map(|v| (line(r), v)))
        .collect::<Vec<_>>();
    let want = expected(c, w.case.pause);
    let mut problems = Vec::new();
    let mut anchors = json!({});
    for i in 0..actual.len().max(want.len()) {
        if want.get(i) != actual.get(i).map(|(_, v)| v) {
            problems.push(json!({"reason":"bench control","expected":want.get(i),"observed":actual.get(i),"ordinal":i+1}));
            break;
        }
    }
    for r in w
        .rows
        .iter()
        .filter(|r| r.what == "crash" && !r.fields["cut"].is_null())
    {
        let id: InputId = serde_json::from_value(r.fields["cut"]["input_id"].clone())
            .map_err(|e| e.to_string())?;
        let a = &tape.projection.answers[&id];
        let trigger = &tape.rows[tape.projection.input_lines[&id] - 1];
        let high = r.fields["cut"]["completed_results"] == 2;
        let ok = if high {
            trigger.why == "message"
                && trigger.fields["from"] == 2
                && trigger.fields["message"]["type"] == "pre_vote_response"
                && f.support.contains_key(&id)
                && a.desires.len() == 4
                && a.schedule.is_some()
                && r.fields["abandoned_desires"]
                    .as_array()
                    .is_some_and(|v| v.len() == 3)
                && f.h.elections.iter().any(|e| {
                    e.owner == NodeId(0)
                        && e.term == r.when / 18
                        && e.term_save > line(trigger)
                        && e.self_vote < line(r)
                        && e.quorum.is_none()
                })
        } else {
            trigger.why == "client"
                && a.desires.len() == 3
                && a.schedule.is_none()
                && f.h.clients.contains_key(&id)
                && f.h
                    .sends
                    .values()
                    .filter(|s| s.input == id && s.serving.is_some())
                    .count()
                    == 2
        };
        if !ok {
            problems.push(
                json!({"reason":"cut on wrong answer","line":line(r),"dispatch":line(trigger)}),
            );
        }
    }
    // First leader and actual Client placement are opening facts. The
    // pair's original leadership is due at 30 even for a cut at 31..33.
    let initial = match c.family.as_str() {
        "R.reset-only" | "R.old-reset" => Some((NodeId(1), 40)),
        "R.high-term" => Some((NodeId(1), 207)),
        "R.stale" | "R.noop-omitted-stale" => Some((NodeId(1), 45)),
        "R.one-way"
        | "R.isolated"
        | "R.equal"
        | "R.own-deadline"
        | "R.pair"
        | "R.noop-omitted-pair" => Some((NodeId(0), 30)),
        _ => None,
    };
    if let Some((old, by)) = initial {
        let client = w.rows.iter().find(|r| r.what == "external");
        let end = client.map_or(w.marker as u64, line);
        let prior = f.h.elections.iter().find(|e| {
            e.owner == old
                && e.quorum
                    .as_ref()
                    .is_some_and(|q| q.at <= by && q.line < end && e.lost.is_none_or(|l| l > end))
        });
        anchors["initial_quorum"] = json!(prior.and_then(|e| e.quorum.as_ref()));
        if prior.is_none() {
            problems.push(json!({"reason":"no declared initial leader","owner":old,"by":by}));
        }
        // R.one-way admits x after the marker. Its placement is outcome
        // evidence, not a precondition for a directed-link failure.
        if let Some(r) = client
            && line(r) < w.marker as u64
        {
            let x = f.h.clients.get(&r.get("input_id")?);
            anchors["placement"] = json!(x);
            if !x.is_some_and(|p| p.value == json!(["cmd", "x"]) && p.save < w.marker as u64) {
                problems.push(json!({"reason":"missing original placement","line":line(r)}));
            }
        }
    }
    if c.inherited() && w.complete && f.at_drain.is_empty() {
        problems.push(json!({"reason":"no readable prefix at drain"}));
    }
    if c.inherited() && !f.at_drain.is_empty() {
        let owner: NodeId =
            serde_json::from_value(c.script["owner"].clone()).map_err(|e| e.to_string())?;
        let old = if owner == NodeId(2) {
            NodeId(1)
        } else {
            NodeId(0)
        };
        let crash = c.script["crash"].as_u64().unwrap();
        let peer = if owner == NodeId(2) {
            NodeId(0)
        } else {
            NodeId(2)
        };
        let up = &f.at_drain[&owner];
        let other = &f.at_drain[&peer];
        let same = up
            .log
            .iter()
            .zip(&other.log)
            .take_while(|(a, b)| a.term == b.term && a.client == b.client && a.value == b.value)
            .count();
        let m = up.log.len() - same;
        let k = u64::from(other.term > up.term);
        let wanted = if c.script["omit_noop"] == true {
            json!([["cmd", "x"]])
        } else {
            json!([["noop"], ["cmd", "x"]])
        };
        anchors["k"] = json!(k);
        anchors["m"] = json!(m);
        anchors["drain_boundary"] = json!(w.boundary(c.t0));
        let mut contact_times = vec![];
        for node in [owner, peer] {
            let d = &f.at_drain[&node];
            let log = json!(d.log.iter().map(|p| &p.value).collect::<Vec<_>>());
            let returning = node == NodeId(0);
            anchors["prefixes"][node.0.to_string()] = json!({"term":d.term,"entries":d.log});
            if (returning && !d.log.is_empty())
                || (!returning && log != wanted)
                || d.term != if returning { 9 * k } else { 1 }
            {
                problems.push(json!({"reason":"wrong term or log at t0","node":node}));
            }
            if !returning {
                let contact = f.contacts.get(&node);
                anchors["contacts"][node.0.to_string()] = json!(contact);
                if let Some(&(at, _, leader)) = contact
                    && leader == old
                    && at + 7 >= crash
                    && at <= crash + 3
                {
                    contact_times.push(at);
                } else {
                    problems.push(json!({"reason":"missing credible contact","node":node}));
                }
            }
        }
        if contact_times.len() == 2 && contact_times[0].abs_diff(contact_times[1]) > 7 {
            problems.push(json!({"reason":"contact skew"}));
        }
        if let Some(node) = c.pause() {
            let last = if node == NodeId(0) {
                Some(c.s)
            } else {
                f.contacts.get(&node).map(|x| x.0)
            };
            if last.map(|t| t + 16 + 14 * node.0 as u64) != w.case.pause.map(|p| p.2)
                || last.is_none()
            {
                problems.push(json!({"reason":"pause not at first election","node":node}));
            }
        }
        if c.script["k"] != k
            || c.script["m"] != m
            || f.h
                .learned
                .iter()
                .any(|l| l.at <= c.t0 && l.entry.value == json!(["cmd", "x"]))
        {
            problems.push(json!({"reason":"not the declared inherited work"}));
        }
        let expected_campaigns = if c.family == "R.high-term" { 10 } else { 1 };
        let before =
            f.h.elections
                .iter()
                .filter(|e| e.self_vote < w.marker as u64)
                .count();
        let rounds = f.polls.iter().filter(|p| p.line < w.marker as u64).count();
        if before != expected_campaigns || rounds != expected_campaigns {
            problems.push(
                json!({"reason":"unexpected opening campaign","elections":before,"polls":rounds}),
            );
        }
        for s in
            f.h.sends
                .values()
                .filter(|s| s.line < w.marker as u64 && c.live().contains(&s.to))
        {
            let row = &w.rows[s.line as usize - 1];
            if row.fields["message"]["type"] == "pre_vote_response"
                && row.fields["message"]["granted"] == true
                && f.h
                    .dispatched
                    .get(&s.id)
                    .is_some_and(|&l| l > w.marker as u64)
            {
                problems.push(json!({"reason":"cross-window grant","line":s.line}));
            }
        }
    }
    let status = if !w.complete {
        "not_established"
    } else if problems.is_empty() {
        "established"
    } else {
        "setup_not_reached"
    };
    Ok(
        json!({"status":status,"controls":actual.iter().map(|(l,_)|l).collect::<Vec<_>>(),"anchors":anchors,"failures":problems}),
    )
}
