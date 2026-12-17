//! The fixed script, the old proposal and its support are three distinct
//! checks. In particular the marker need not already contain a choice.
use super::*;
use crate::paxos_time::wire::Message;
use crate::tape::Event;

fn controls(c: &Cell, s: u64) -> Vec<Value> {
    if c.race() {
        let mut a = vec![
            json!([0, "spawn", 0]),
            json!([0, "crash", 0, null]),
            json!([0, "spawn", 2]),
            json!([s, "spawn", 1]),
            json!([s, "interval"]),
        ];
        if let Some((n, start, end)) = churn::pause(c) {
            a.extend([json!([start, "pause", n]), json!([end, "resume", n])]);
        }
        return a;
    }
    let mut a: Vec<_> = c
        .members()
        .into_iter()
        .map(|n| json!([0, "spawn", n]))
        .collect();
    if c.cold() {
        if c.id == cases::AVAILABILITY {
            a.extend([json!([0, "crash", 1, null]), json!([0, "crash", 2, null])]);
        }
    } else if c.returning() {
        a.extend([json!([8, "arm_crash", 0, 1]), json!([9, "crash", 0, 1])]);
        if c.high_return() {
            a.extend([
                json!([9, "recover", 0]),
                json!([17, "arm_crash", 0, 1]),
                json!([18, "crash", 0, 1]),
            ]);
        }
        a.push(json!([40, "recover", 0]));
    } else if c.dead() {
        a.extend([
            json!([40, "crash", 0, null]),
            json!([s.saturating_sub(1), "arm_crash", 1, c.script["cut"]]),
            json!([s, "crash", 1, c.script["cut"]]),
        ]);
    } else if c.nack_first() {
        a.extend([
            json!([0, "crash", 2, null]),
            json!([8, "arm_crash", 0, 1]),
            json!([9, "crash", 0, 1]),
            json!([11, "recover", 0]),
        ]);
    } else if c.failover() {
        a.push(json!([c.s, "crash", 0, null]));
    } else if c.hidden() {
        let others = [0, 1, 3, 4, 5];
        for n in others {
            a.push(json!([0, "crash", n, null]));
        }
        for t in [31, 62, 93, 124] {
            a.extend([
                json!([t - 1, "arm_crash", 2, 1]),
                json!([t, "crash", 2, 1]),
                json!([t, "recover", 2]),
            ]);
        }
        let first = if c.hidden_two() { 4 } else { 5 };
        a.extend([
            json!([124, "recover", first]),
            json!([155, "crash", 2, null]),
            json!([157, "crash", first, null]),
        ]);
        if c.hidden_two() {
            a.extend([
                json!([157, "recover", 2]),
                json!([187, "arm_crash", 2, 1]),
                json!([188, "crash", 2, 1]),
                json!([188, "recover", 2]),
                json!([188, "recover", 5]),
                json!([219, "crash", 2, null]),
                json!([221, "crash", 5, null]),
            ]);
        }
        for n in others {
            a.push(json!([s, "recover", n]));
        }
    } else if c.orphan() {
        a.extend([
            json!([40, "arm_crash", 0, 3]),
            json!([40,"external",0,{"type":"propose","value":"v"}]),
            json!([40, "crash", 0, 3]),
        ]);
    } else {
        for n in 3..6 {
            a.push(json!([40, "crash", n, null]));
        }
        for v in ["x0", "x1", "x2"] {
            a.push(json!([40,"external",0,{"type":"propose","value":v}]));
        }
        a.extend([
            json!([41,"external",0,{"type":"propose","value":"x3"}]),
            json!([41, "crash", 0, null]),
        ]);
        for n in 3..6 {
            a.push(json!([41, "recover", n]));
        }
    }
    a.push(json!([s, "interval"]));
    if c.script["pause"] == 0 {
        a.extend([json!([8, "pause", 0]), json!([9, "resume", 0])]);
    }
    if c.id == cases::QUEUE {
        for v in ["x3", "y", "x3"] {
            a.push(json!([41,"external",1,{"type":"propose","value":v}]));
        }
    }
    a
}
pub(super) fn control(r: &Event) -> Option<Value> {
    let n = r.fields.get("node");
    Some(match r.what.as_str() {
        "spawn" | "recover"
            if r.fields["offset"] == 0
                && (r.what == "spawn" || r.fields["outcome"] == "fulfilled") =>
        {
            json!([r.when, r.what, n])
        }
        "crash" => json!([r.when, r.what, n, r.fields["cut"]["completed_results"]]),
        "arm_crash" => json!([r.when, r.what, n, r.fields["completed_results"]]),
        "external" => json!([r.when, r.what, r.fields["to"], r.fields["message"]]),
        "interval" => json!([r.when, r.what]),
        "pause" | "resume" => json!([r.when, r.what, n]),
        "spawn" | "recover" | "partition" => {
            json!([r.when, r.what, "unexpected"])
        }
        _ => return None,
    })
}
fn at<'a>(w: &'a Window, l: u64) -> &'a Event {
    &w.rows[l as usize - 1]
}

pub(super) fn inspect(w: &Window, c: &Cell, f: &Facts) -> Value {
    let marker = w.marker as u64;
    let script = controls(c, w.case.s);
    let t0 = w.case.s + w.case.drain;
    let mut observed = Vec::new();
    let mut faults = vec![];
    let mut cuts = vec![];
    for r in w.rows {
        if let Some(actual) = control(r) {
            if script.get(observed.len()) != Some(&actual) {
                faults.push(
                    json!({"line":line(r),"expected":script.get(observed.len()),"actual":actual}),
                );
            }
            observed.push(line(r));
        }
        if r.what == "crash" && !r.fields["cut"].is_null() {
            // A full-answer cut has no abandoned-input id. The arm still names its input.
            let id = &r.fields["cut"]["input_id"];
            let dispatch = w
                .rows
                .iter()
                .find(|x| x.what == "dispatch" && &x.fields["input_id"] == id);
            let results: Vec<_> = w
                .rows
                .iter()
                .filter(|x| {
                    x.what == "result"
                        && &x.fields["parent_input_id"] == id
                        && x.fields["outcome"] == "fulfilled"
                })
                .collect();
            let suffix = r.fields["abandoned_desires"].as_array().map(Vec::len);
            let valid = if c.dead() {
                split::cut(c, dispatch, &results, suffix)
            } else if c.hidden() || c.nack_first() || c.returning() {
                dispatch.is_some_and(|x| x.why == "wake")
                    && matches!(results.as_slice(), [x] if x.why == "save"
                        && x.fields["record"]["record"] == "campaign_reserved")
                    && suffix == Some(6)
            } else {
                dispatch.is_some_and(|x| x.why == "client")
                    && results.len() == 3
                    && results.iter().enumerate().all(|(i, x)| {
                        x.why == "send"
                            && x.fields["to"] == i
                            && x.fields["message"]["type"] == "accept"
                    })
                    && suffix == Some(0)
            };
            let fact = json!({"crash":line(r),"dispatch":dispatch.map(line),"results":results.iter().map(|r|line(r)).collect::<Vec<_>>(),"abandoned":suffix});
            if !valid {
                faults.push(json!({"cut":fact}));
            }
            cuts.push(fact);
        }
    }
    if observed.len() < script.len() {
        faults.push(json!({"missing":script[observed.len()],"line":w.rows.len()}));
    }
    let old: Vec<_> = f
        .reservations
        .iter()
        .filter(|(_, s)| s.line < marker)
        .collect();
    let promises: Vec<_> = f.promises.iter().filter(|(_, s)| s.line < marker).collect();
    let mut report = json!({"marker":marker,"control_lines":observed,"cuts":cuts,"earlier_reservations":old,"opening_promises":promises,"t0_boundary":w.boundary(t0)});
    if c.cold() || c.race() {
        // The final Start belongs to the opening, including for the
        // deliberately broken publisher. Producing an arm is not setup.
        let starts: Vec<_> = w.rows[..w.marker - 1]
            .iter()
            .filter(|r| r.what == "dispatch" && r.why == "start")
            .map(line)
            .collect();
        if starts.len() != 3
            || !old.is_empty()
            || !promises.is_empty()
            || !w.opening.pending.is_empty()
            || !w.opening.arrived.is_empty()
        {
            let kind = if c.race() {
                "staggered_opening"
            } else {
                "cold_opening"
            };
            faults.push(json!({"kind":kind,"line":marker}));
        }
        report["starts"] = json!(starts);
    } else if c.returning() {
        returning::opening(w, c, f, &mut report, &mut faults);
    } else if c.hidden() || c.nack_first() {
        split::prefix(w, c, f, &mut report, &mut faults);
    } else {
        let crash = if c.dead() { 40 } else { c.s };
        let b = Ballot(1, NodeId(0));
        let old_epoch = f.epochs.iter().find(|e| e.ballot == b);
        let owner_death = w
            .rows
            .iter()
            .find(|r| r.what == "crash" && r.fields["node"] == 0)
            .map(line);
        if old.len() != 1 + usize::from(c.dead())
            || old[0].0 != b
            || !old_epoch.is_some_and(|e| {
                e.ready.when <= 40
                    && e.death.is_some()
                    && e.death == owner_death
                    && e.preemption.is_none()
                    && e.blocking.is_none()
                    && coverage(e, c, crash).0
            })
        {
            faults.push(json!({"kind":"old_service","line":marker}));
        }
        report["old_epoch"] = json!(old_epoch);
        let contacts: Vec<_> = [1, 2]
            .into_iter()
            .filter_map(|n| {
                f.packets
                    .values()
                    .filter(|p| p.to == NodeId(n) && p.message == Message::Heartbeat { ballot: b })
                    .filter_map(|p| p.delivered)
                    .filter(|s| {
                        s.when <= crash + 3
                            && s.when >= crash - 7
                            && (live(w, *s)
                                || (c.dead()
                                    && s.node == NodeId(1)
                                    && w.opening.incarnations.get(&s.node) == Some(&s.life)))
                    })
                    .max_by_key(|s| s.line)
            })
            .collect();
        if contacts.len() != 2 || contacts[0].when.abs_diff(contacts[1].when) > 7 {
            faults.push(json!({"kind":"last_contact","boundary":w.boundary(crash+3)}));
        }
        report["contacts"] = json!(contacts);
        if c.dead() {
            split::visible(w, c, f, &mut report, &mut faults);
        } else if !c.failover() {
            transfer(w, c, f, b, &mut report, &mut faults);
        }
    }
    report["status"] = json!(if w.boundary(t0).is_none() {
        "not_established"
    } else if faults.is_empty() {
        "established"
    } else {
        "setup_not_reached"
    });
    report["faults"] = json!(faults);
    report
}

// Idle failover has no client occurrence to locate, transfer or learn.
fn transfer(
    w: &Window,
    c: &Cell,
    f: &Facts,
    b: Ballot,
    report: &mut Value,
    faults: &mut Vec<Value>,
) {
    let marker = w.marker as u64;
    let slot = if c.orphan() { 0 } else { 3 };
    let work = f
        .proposals
        .iter()
        .find(|p| p.ballot == b && p.slot == Slot(slot) && p.issued.line < marker);
    let support: Vec<_> = work
        .into_iter()
        .flat_map(|p| p.supports.iter())
        .filter(|s| s.when <= c.t0 && live(w, **s))
        .collect();
    let voters: BTreeSet<_> = support.iter().map(|s| s.node).collect();
    let required: BTreeSet<_> = c
        .config()
        .acceptors
        .into_iter()
        .filter(|n| w.case.live.contains(n))
        .collect();
    let chosen = voters.len() > c.config().acceptors.len() / 2;
    report["old_work"] = json!({"slot":slot,"client":work.map(|p|&p.origin),"issued":work.map(|p|p.issued),
            "sends":work.map(|p|&p.sends),"support_by_t0":support,"chosen_by_t0":chosen});
    if voters != required
        || !work.is_some_and(|p| {
            p.issued == p.origin.client
                && p.sends.len() == 3
                && p.sends.iter().all(|s| s.line < marker)
                && p.origin.value == if c.orphan() { "v" } else { "x3" }
        })
        || f.knowledge.iter().any(|k| k.at.when <= c.t0)
    {
        faults.push(json!({"kind":"transfer_opening","boundary":w.boundary(c.t0)}));
    }
    if !c.orphan() {
        let mut drops = vec![];
        let mut replies = vec![];
        for p in f.packets.values() {
            match &p.message {
                Message::Accept { ballot, slot, .. }
                    if *ballot == b && slot.0 < 3 && p.send.when == 40 =>
                {
                    if let Some(l) = p.dropped
                        && at(w, l).when == 41
                    {
                        drops.push(l);
                    }
                }
                Message::Accepted { ballot, slot, .. }
                    if *ballot == b && slot.0 == 3 && p.to == NodeId(0) =>
                {
                    if let Some(l) = p.dropped
                        && at(w, l).when <= c.t0
                    {
                        replies.push(l);
                    }
                }
                _ => (),
            }
        }
        if drops.len() != 9 || replies.len() != 3 {
            faults.push(json!({"kind":"sparse_drops","boundary":w.boundary(c.t0)}));
        }
        report["dropped_accepts"] = json!(drops);
        report["dropped_replies"] = json!(replies);
    }
}
