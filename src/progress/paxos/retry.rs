//! One loss history, two independent progress windows. A retry preserves
//! the old vote: its quorum has one leg on each side of the recovery.
use super::*;
use crate::progress::fulfilled;
use crate::tape::Event;
use crate::timed_paxos_account::Vote;
use serde::Serialize;

const ATTEMPT: Ballot = Ballot(1, NodeId(0));

fn sends<'a>(rows: &'a [Event], kind: &str) -> Vec<&'a Event> {
    rows.iter()
        .filter(|r| fulfilled(r, "send") && r.fields["message"]["type"] == kind)
        .collect()
}
fn reservations(rows: &[Event]) -> Vec<&Event> {
    rows.iter()
        .filter(|r| fulfilled(r, "save") && r.fields["record"]["record"] == "campaign_reserved")
        .collect()
}
fn delivered<'a>(rows: &'a [Event], send: &Event) -> Option<&'a Event> {
    rows.iter().find(|r| {
        matches!(r.what.as_str(), "dispatch" | "drop")
            && r.why == "message"
            && r.fields["message_id"] == send.fields["message_id"]
    })
}
fn parent<'a>(rows: &'a [Event], effect: &Event) -> Option<&'a Event> {
    rows.iter()
        .find(|r| r.what == "dispatch" && r.fields["input_id"] == effect.fields["parent_input_id"])
}

// Projection certifies envelope identity, not what the replies prove.
// Read observable chains even after a defective answer stops the account.
// Only a certificate also matched by the account can earn phase credit.
#[derive(Serialize)]
struct Chain {
    voter: NodeId,
    life: crate::Incarnation,
    ballot: Ballot,
    request: u64,
    received: u64,
    save: u64,
    reply: u64,
    dispatch: u64,
    when: u64,
}

fn chain(rows: &[Event], request: &Event) -> Option<Chain> {
    let d = delivered(rows, request)?;
    if d.what != "dispatch" {
        return None;
    }
    let m = &request.fields["message"];
    let ballot: Ballot = serde_json::from_value(m["ballot"].clone()).ok()?;
    let voter: NodeId = d.get("to").ok()?;
    let life = d.get("incarnation").ok()?;
    let effects = |kind| {
        rows.iter()
            .find(|r| fulfilled(r, kind) && r.fields["parent_input_id"] == d.fields["input_id"])
    };
    let save = effects("save")?;
    let reply = effects("send")?;
    let ack = delivered(rows, reply)?;
    let p1 = m["type"] == "prepare";
    let record = if p1 {
        json!({"record":"promised","ballot":ballot,"from_slot":0})
    } else {
        json!({"record":"accepted","ballot":ballot,"slot":0,"value":"v"})
    };
    let answer = &reply.fields["message"];
    let matches = if p1 {
        m["from_slot"] == 0 && answer["type"] == "promise" && answer["from_slot"] == 0
    } else {
        m["slot"] == 0
            && m["value"] == "v"
            && answer["type"] == "accepted"
            && answer["slot"] == 0
            && answer["value"] == "v"
    };
    (matches
        && request.fields["node"] == 0
        && ballot.1 == NodeId(0)
        && save.fields["record"] == record
        && line(save) < line(reply)
        && answer["ballot"] == json!(ballot)
        && ack.what == "dispatch"
        && ack.fields["to"] == 0
        && ack.fields["incarnation"] == request.fields["incarnation"])
        .then(|| Chain {
            voter,
            life,
            ballot,
            request: line(request),
            received: line(d),
            save: line(save),
            reply: line(reply),
            dispatch: line(ack),
            when: ack.when,
        })
}

fn chains(rows: &[Event], kind: &str) -> Vec<Chain> {
    let mut v: Vec<_> = sends(rows, kind)
        .into_iter()
        .filter_map(|s| chain(rows, s))
        .collect();
    v.sort_by_key(|p| p.dispatch);
    v
}
fn matches_vote(q: &Chain, v: &Vote) -> bool {
    q.voter == v.backing.node
        && q.life == v.backing.life
        && q.save == v.backing.line
        && q.request == v.request_send.line
        && q.reply == v.reply_send.line
        && q.dispatch == v.dispatch.line
}

// Exact controls, in row order; the first outage follows cold Start,
// the second begins only after the client turn. The script, not the
// location of a successful protocol answer, fixes each boundary.
fn controls(rows: &[Event], second: bool) -> bool {
    let mut expected: Vec<_> = (0..6).map(|n| json!([0, "spawn", n])).collect();
    for (down, up) in [(0, 11), (20, 22)] {
        for n in [4, 5] {
            expected.push(json!([down, "crash", n, null]));
        }
        for n in [4, 5] {
            expected.push(json!([up, "recover", n]));
        }
        if up == 11 {
            expected.push(json!([11, "interval"]));
            if !second {
                break;
            }
            expected.push(json!([20,"external",0,{"type":"propose","value":"v"}]));
        }
    }
    rows.iter().filter_map(setup::control).eq(expected)
}

fn batch(rows: &[Event], phase: &str, t: u64, targets: &[i32]) -> bool {
    let expected = if phase == "prepare" {
        json!({"type":"prepare","ballot":ATTEMPT,"from_slot":0})
    } else {
        json!({"type":"accept","ballot":ATTEMPT,"slot":0,"value":"v"})
    };
    let mut actual = vec![];
    for s in sends(rows, phase).into_iter().filter(|s| s.when == t) {
        let cause = if t == 20 { "client" } else { "wake" };
        if s.fields["node"] != 0
            || s.fields["message"] != expected
            || parent(rows, s).is_none_or(|p| p.why != cause || p.when != t)
        {
            return false;
        }
        actual.push(s.fields["to"].clone());
    }
    json!(actual) == json!(targets)
}

fn first_attempt(w: &Window, phase: &str, sent: u64, votes: &[Chain]) -> Value {
    let earlier = &w.rows[..w.marker];
    let drops: Vec<_> = sends(earlier, phase)
        .into_iter()
        .filter(|s| s.when == sent)
        .filter_map(|s| {
            delivered(earlier, s)
                .filter(|d| {
                    d.what == "drop"
                        && d.when == sent + 1
                        && d.fields["reason"] == "crashed_recipient"
                })
                .map(|d| json!({"send":line(s),"drop":line(d),"to":d.fields["to"]}))
        })
        .collect();
    let prior: Vec<_> = votes
        .iter()
        .filter(|v| v.dispatch <= w.marker as u64)
        .collect();
    let ok = batch(earlier, phase, sent, &[3, 4, 5])
        && drops.len() == 2
        && drops[0]["to"] == 4
        && drops[1]["to"] == 5
        && matches!(prior.as_slice(),[v] if v.voter==NodeId(3) && v.ballot==ATTEMPT && v.when==w.case.s);
    json!({"matched":ok,"drops":drops,"replies":prior})
}

fn attempt(w: &Window, f: &Facts, phase: &str, votes: &[Chain]) -> bool {
    let [first, next, ..] = votes else {
        return false;
    };
    let p1 = phase == "prepare";
    let due = if p1 { 17 } else { 28 };
    if first.voter != NodeId(3)
        || first.dispatch > w.marker as u64
        || next.voter != NodeId(4)
        || next.request <= w.marker as u64
        || next.when != due + 2
        || first.ballot != ATTEMPT
        || next.ballot != ATTEMPT
        || w.rows[next.request as usize - 1].when != due
    {
        return false;
    }
    let [(ballot, saved)] = f.reservations.as_slice() else {
        return false;
    };
    let [epoch] = f.epochs.as_slice() else {
        return false;
    };
    if *ballot != ATTEMPT
        || epoch.ballot != *ballot
        || epoch.reservation != *saved
        || saved.when != 9
        || saved.line >= first.request
        || epoch.preemption.is_some()
        || epoch.death.is_some()
        || epoch.blocking.is_some()
        || !epoch.beats.is_empty()
        || f.fault.is_some()
    {
        return false;
    }
    // Request and reply identities differ across deliveries; their
    // reservation is shared. Voters 4 and 5 are new incarnations.
    for s in sends(w.outcome(), phase) {
        if !s
            .get("message_id")
            .ok()
            .and_then(|id| f.packets.get(&id))
            .is_some_and(|p| p.send.line == line(s) && p.backing == Some(*saved))
        {
            return false;
        }
    }
    let certified = |a: &Vote, b: &Vote| matches_vote(first, a) && matches_vote(next, b);
    if p1 {
        epoch.ready.line == next.dispatch
            && epoch.ready.when == 19
            && matches!(epoch.quorum.as_slice(),[a,b] if certified(a,b))
    } else {
        let [p] = f.proposals.as_slice() else {
            return false;
        };
        let [client] = f.clients.as_slice() else {
            return false;
        };
        p.ballot == *ballot
            && p.slot == Slot(0)
            && p.adopted_from.is_none()
            && p.origin.client == client.client
            && p.issued == client.client
            && p.issued.when == 20
            && client.value == "v"
            && p.learned.is_some_and(|s| s.line == next.dispatch)
            && p.votes.len() == 2
            && p.votes
                .get(&NodeId(3))
                .zip(p.votes.get(&NodeId(4)))
                .is_some_and(|(a, b)| certified(a, b))
            && p.sends
                .iter()
                .map(|s| s.line)
                .eq(sends(w.outcome(), "accept").into_iter().map(line))
    }
}

fn retry_wake(w: &Window, due: u64, kind: &str) -> Value {
    let rows = w.outcome();
    let arms: Vec<_> = rows
        .iter()
        .filter(|r| fulfilled(r, "schedule") && r.fields["node"] == 0 && r.when < due)
        .collect();
    let armed = arms.iter().rfind(|r| r.fields["deadline"] == due);
    let last = arms.last();
    let wake = rows
        .iter()
        .find(|r| r.what == "dispatch" && r.why == "wake" && r.fields["to"] == 0 && r.when == due);
    let sent: Vec<_> = sends(rows, kind)
        .into_iter()
        .filter(|s| s.when == due)
        .collect();
    // The right two Accepts do not excuse a second Prepare batch
    // in the same Wake. Inspect the whole answer, not a filtered view.
    let extra: Vec<_> = rows
        .iter()
        .filter(|s| {
            fulfilled(s, "send")
                && wake.is_some_and(|d| s.fields["parent_input_id"] == d.fields["input_id"])
                && s.fields["message"]["type"] != kind
        })
        .map(line)
        .collect();
    let status = if armed.is_none() {
        "never_armed"
    } else if last.is_none_or(|r| r.fields["deadline"] != due) {
        "superseded"
    } else if wake.is_none() {
        "not_serviced"
    } else if rows
        .iter()
        .any(|r| fulfilled(r, "save") && r.fields["node"] == 0 && r.when == due)
    {
        "new_reservation"
    } else if !extra.is_empty() {
        "extra_sends"
    } else if sent.is_empty() {
        "missing_sends"
    } else if !batch(rows, kind, due, &[4, 5]) {
        "wrong_batch"
    } else {
        "retransmitted"
    };
    let mut report = json!({"due":due,"registration":armed.map(|r|line(r)),"last_registration":last.map(|r|line(r)),
        "wake":wake.map(line),"sends":sent.into_iter().map(line).collect::<Vec<_>>(),
        "status":status,"boundary":w.boundary(due)});
    if !extra.is_empty() {
        report["extra_sends"] = json!(extra);
    }
    report
}

fn phase(w: &Window, c: &Cell, f: &Facts, second: bool) -> Result<Value> {
    let (kind, sent) = if second {
        ("accept", 20)
    } else {
        ("prepare", 9)
    };
    let due = sent + 8;
    let rows = w.outcome();
    let votes = chains(rows, kind);
    let opening = first_attempt(w, kind, sent, &votes);
    // Each phase owes continuity through its own horizon. Keep the
    // remaining rows for host obligations incurred by that horizon.
    let host = host::measure_from_empty(w, &c.config().acceptors, w.case.horizon)?;
    let empty = w.opening.pending.is_empty() && w.opening.arrived.is_empty();
    let wake = retry_wake(w, due, kind);
    let literal = controls(rows, second)
        && empty
        && opening["matched"] == true
        && !rows
            .iter()
            .any(|r| fulfilled(r, "send") && r.fields["delay"] != 1)
        // A one-tick late service is inside the host bound, but not
        // the literal punctual history. An omitted arm is not lateness.
        && !(wake["status"]=="not_serviced" && rows.iter().any(|r| {
            r.what == "dispatch" && r.why == "wake" && r.fields["to"]==0 && r.when == due+1
        }));
    let setup = if !w.complete {
        "not_established"
    } else if literal {
        "established"
    } else {
        "setup_not_reached"
    };
    let straddles = attempt(w, f, kind, &votes);
    let met = straddles
        && wake["status"] == "retransmitted"
        && sends(rows, kind).len() == 5
        && f.retries
            .iter()
            .filter(|s| s.line > w.marker as u64)
            .map(|s| s.when)
            .eq([due]);
    let observation = if !w.complete {
        "incomplete"
    } else if met {
        "met"
    } else {
        "missed"
    };
    let conclusion = if setup == "setup_not_reached" {
        "not_established"
    } else {
        conclusion(
            host["status"].as_str().unwrap(),
            setup,
            observation,
            false,
            false,
        )
    };
    Ok(
        json!({"phase":kind,"opening":w.marker,"starts_at":w.case.s,"through":w.case.horizon,
        "host_through":w.case.horizon+w.case.tail,"host_boundary":w.boundary(w.case.horizon+w.case.tail),
        "setup":{"status":setup,"empty_backlog":empty,"initial":opening},
        "premises":host,"retry":wake,"observed_chains":votes,"same_attempt":straddles,
        "by":due+2,"deadline_boundary":w.boundary(due+2),"observation":observation,
        "conclusion":conclusion,"fault":f.fault}),
    )
}

// Quorum dispatch supplies local knowledge; peer Commit needs its own
// Chosen dispatch. A broadcast to self is not a second Commit.
fn work(w: &Window, f: &Facts) -> (Value, Value) {
    let rows = w.outcome();
    let client = rows
        .iter()
        .find(|r| r.what == "dispatch" && r.why == "client");
    let allocated = client.is_some_and(|d| {
        sends(rows, "accept")
            .iter()
            .any(|s| s.fields["parent_input_id"] == d.fields["input_id"])
    });
    let commits: Vec<_> = rows.iter().filter(|r| fulfilled(r, "commit")).collect();
    let learned = f.proposals.first().and_then(|p| p.learned);
    let chosen = sends(rows, "chosen");
    let mut targets = vec![];
    let mut missing = vec![];
    let mut ok =
        commits.len() == 3 && chosen.len() == 3 && f.knowledge.len() == 3 && f.fault.is_none();
    for n in 0..3 {
        let by = if n == 0 { 30 } else { 31 };
        let commit = commits
            .iter()
            .copied()
            .find(|r| r.fields["node"] == n && r.fields["slot"] == 0 && r.fields["entry"] == "v");
        let sent = chosen.get(n).copied();
        let receipt = sent.and_then(|s| delivered(rows, s));
        let dispatch = commit.and_then(|r| parent(rows, r));
        let matches = sent.is_some_and(|s| {
            s.fields["to"] == n
                && s.fields["message"]
                    == json!({"type":"chosen","ballot":ATTEMPT,"slot":0,"value":"v"})
                && parent(rows, s).is_some_and(|d| Some(line(d)) == learned.map(|v| v.line))
        }) && receipt.is_some_and(|r| r.what == "dispatch" && r.when == 31)
            && dispatch.is_some_and(|d| {
                Some(line(d))
                    == if n == 0 {
                        learned.map(|s| s.line)
                    } else {
                        receipt.map(line)
                    }
            })
            && commit.is_some_and(|r| {
                r.when <= by
                    && f.knowledge.iter().any(|k| {
                        k.at.line == line(r)
                            && k.ballot == ATTEMPT
                            && k.slot == Slot(0)
                            && Some(k.origin.client.line) == client.map(line)
                    })
            });
        if commit.is_none() {
            missing.push(n);
        }
        ok &= matches;
        targets.push(
            json!({"node":n,"by":by,"chosen":sent.map(line),"receipt":receipt.map(line),
            "commit":commit.map(line),"when":commit.map(|r|r.when),"certified":matches}),
        );
    }
    let status = if !w.complete || client.is_none() {
        "not_established"
    } else if !missing.is_empty() {
        "pending"
    } else if f.fault.is_some() {
        "not_established"
    } else {
        "none"
    };
    (
        json!({"observation":if !w.complete {"incomplete"}else if ok {"met"}else{"missed"},
        "by":[30,31],"targets":targets}),
        json!({"status":status,"client":client.map(line),"allocated":allocated,"missing":missing}),
    )
}

fn at_rest(rows: &[Event], end: u64) -> Result<Value> {
    let boundary = rows.partition_point(|r| r.when <= end);
    let p = Projection::from_rows(&rows[..boundary])?;
    let clear = p.pending.is_empty()
        && p.arrived.is_empty()
        && p.clocks
            .values()
            .all(|c| c.registration.is_none_or(|t| t.0 > c.offset + end));
    Ok(json!({"line":boundary,"settled":clear}))
}

pub(super) fn assess(w: Window<'_>, c: &Cell, mut r: Value) -> Result<Value> {
    // The only interval row binds the whole script. The final Start at
    // 22 completes before the next advance, not before an inferred win.
    let end = w.rows.partition_point(|e| e.when <= 22);
    let mut first = contract(c);
    first.horizon = 19;
    let p1 = Window {
        case: &first,
        rows: &w.rows[..end],
        marker: w.marker,
        opening: w.opening.clone(),
        complete: w.rows.get(end).is_some(),
        next_advance: w.rows.get(end).map(line),
    };
    let cfg = c.config();
    let first_facts = account::read(p1.outcome(), &cfg);
    let mut a = phase(&p1, c, &first_facts, false)?;
    let rest = at_rest(w.rows, 19)?;
    a["at_close"] = rest.clone();
    a["quorum"] = json!(first_facts.epochs.first());
    let mut second = contract(c);
    second.s = 22;
    let f = account::read(w.rows, &cfg);
    let p2 = if p1.complete {
        let win = Window {
            case: &second,
            rows: w.rows,
            marker: end,
            opening: Projection::from_rows(&w.rows[..end])?,
            complete: w.complete,
            next_advance: w.next_advance,
        };
        phase(&win, c, &f, true)?
    } else {
        json!({"setup":{"status":"not_established"},"premises":{"status":"not_established"},"conclusion":"not_established"})
    };
    let phases = [&a, &p2];
    let premises = if phases.iter().any(|p| p["premises"]["status"] == "failed") {
        "failed"
    } else if w.complete {
        "established"
    } else {
        "not_established"
    };
    let setup = if !w.complete {
        "not_established"
    } else if phases.iter().all(|p| p["setup"]["status"] == "established") && controls(w.rows, true)
    {
        "established"
    } else {
        "setup_not_reached"
    };
    let (mut knowledge, open) = work(&w, &f);
    // If the original Accept never crossed the second opening, retain
    // any actual Commit sites without claiming a second-window violation.
    knowledge["conclusion"] = if p2["setup"]["status"] == "setup_not_reached" {
        json!("not_established")
    } else {
        json!(conclusion(
            p2["premises"]["status"].as_str().unwrap(),
            p2["setup"]["status"].as_str().unwrap(),
            knowledge["observation"].as_str().unwrap(),
            false,
            false
        ))
    };
    let saves = reservations(w.rows);
    let only = matches!(saves.as_slice(),[s] if s.when==9 && s.fields["node"]==0 && s.fields["record"]["ballot"]==json!(ATTEMPT));
    // Targetless heartbeat duties still run, but neither the timer
    // nor a nonexistent remote send supplies evidence of authority.
    let wakes: Vec<_> = w
        .rows
        .iter()
        .filter(|r| r.what == "dispatch" && r.why == "wake" && r.fields["to"] == 0)
        .collect();
    let schedule_ok = wakes
        .iter()
        .map(|r| r.when)
        .eq([9, 17, 23, 27, 28, 31, 35, 39, 43, 47, 51]);
    let trace = only
        && schedule_ok
        && rest["settled"] == true
        && f.fault.is_none()
        && f.retries.iter().map(|s| s.when).eq([17, 28])
        && sends(w.rows, "prepare").len() == 5
        && sends(w.rows, "accept").len() == 5
        && phases.iter().all(|p| p["conclusion"] == "satisfied");
    let verified = w.complete
        && trace
        && premises == "established"
        && setup == "established"
        && knowledge["conclusion"] == "satisfied"
        && open["status"] == "none";
    let stopped = w
        .rows
        .iter()
        .find(|x| x.what == "result" && x.fields["outcome"] == "refused");
    r["verdict"] = json!(if stopped.is_some() {
        "stopped_by_inhabitant"
    } else if premises == "failed" {
        "no_conclusion"
    } else if !w.complete {
        "not_established"
    } else if verified {
        "supplement_verified"
    } else if setup != "established" && a["conclusion"] != "violated" {
        "setup_not_reached"
    } else {
        "supplement_miss"
    });
    r["premises"] = json!({"status":premises,"live":[0,1,2,3,4,5],"unavailable":[4,5],
        "outages":[[0,11],[20,22]],"windows":[[11,19],[22,50]]});
    let controls: Vec<_> = w
        .rows
        .iter()
        .filter_map(|e| setup::control(e).map(|v| json!({"line":line(e),"action":v})))
        .collect();
    r["setup"] = json!({"status":setup,"controls":controls});
    r["trace"] = json!({"status":if !w.complete {"incomplete"} else if trace {"met"}else{"missed"},
        "reservation_lines":saves.iter().map(|s|line(s)).collect::<Vec<_>>(),
        "reservations":saves.iter().map(|s|&s.fields["record"]["ballot"]).collect::<Vec<_>>(),
        "wake_lines":wakes.into_iter().map(line).collect::<Vec<_>>(),"schedule_checked":schedule_ok,
        "prepares":chains(w.rows,"prepare"),"accepts":chains(w.rows,"accept"),
        "fault":f.fault,"retries":f.retries,"stop":stopped.map(line)});
    r["acquisition"] = a;
    r["phase_two"] = p2;
    r["knowledge"] = knowledge;
    r["open_work"] = open;
    r["supplement"] = json!({"verified":verified,"through":50});
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scenarios;
    use std::io;

    #[test]
    fn matching_ticks_alone_cannot_supply_either_retained_vote() {
        let c = cases::cell("P.retry").unwrap();
        let sim = scenarios::capture(&c.id, Box::new(io::sink())).unwrap();
        let rows = sim.rows();
        let projection = sim.check_projection().unwrap();
        let case = contract(c);
        for kind in ["prepare", "accept"] {
            let first = kind == "prepare";
            let marker = if first {
                projection.interval.unwrap()
            } else {
                rows.partition_point(|r| r.when <= 22)
            };
            let w = Window {
                case: &case,
                rows,
                marker,
                opening: Projection::from_rows(&rows[..marker]).unwrap(),
                complete: true,
                next_advance: None,
            };
            let f = account::read(rows, &c.config());
            let mut votes = chains(rows, kind);
            assert!(attempt(&w, &f, kind, &votes));
            let old = votes[0].dispatch;
            votes[0].dispatch = marker as u64 + 1;
            assert!(!attempt(&w, &f, kind, &votes));
            votes[0].dispatch = old;
            votes[1].ballot = Ballot(2, NodeId(0));
            assert!(!attempt(&w, &f, kind, &votes));
            votes[1].ballot = ATTEMPT;
            votes[1].save = votes[0].save;
            assert!(!attempt(&w, &f, kind, &votes));
            let votes = chains(rows, kind);
            let mut f = account::read(rows, &c.config());
            if first {
                f.epochs[0].quorum.remove(0);
            } else {
                f.proposals[0].votes.remove(&NodeId(3));
            }
            assert!(!attempt(&w, &f, kind, &votes));
        }
    }

    #[test]
    fn one_reservation_and_one_client_back_every_transmission() {
        let c = cases::cell("P.retry").unwrap();
        let sim = scenarios::capture(&c.id, Box::new(io::sink())).unwrap();
        let rows = sim.rows();
        let case = contract(c);
        let marker = rows.partition_point(|r| r.when <= 22);
        let w = Window {
            case: &case,
            rows,
            marker,
            opening: Projection::from_rows(&rows[..marker]).unwrap(),
            complete: true,
            next_advance: None,
        };
        let votes = chains(rows, "accept");
        let mut f = account::read(rows, &c.config());
        let second = f.proposals[0].sends[3];
        f.packets
            .values_mut()
            .find(|p| p.send == second)
            .unwrap()
            .backing = None;
        assert!(!attempt(&w, &f, "accept", &votes));
        let mut f = account::read(rows, &c.config());
        f.proposals[0].origin.client.line += 1;
        assert!(!attempt(&w, &f, "accept", &votes));
    }

    // Coordinated ledger and chain edits keep their mutual agreement.
    // The independent judgment still has to refuse the changed evidence.
    fn with<R>(kind: &str, check: impl FnOnce(&Window, &Cell, Facts, Vec<Chain>) -> R) -> R {
        let c = cases::cell("P.retry").unwrap();
        let sim = scenarios::capture(&c.id, Box::new(io::sink())).unwrap();
        let rows = sim.rows();
        let end = rows.partition_point(|r| r.when <= 22);
        let mut case = contract(c);
        let (rows, marker) = if kind == "prepare" {
            case.horizon = 19;
            (
                &rows[..end],
                sim.check_projection().unwrap().interval.unwrap(),
            )
        } else {
            case.s = 22;
            (rows, end)
        };
        let w = Window {
            case: &case,
            rows,
            marker,
            opening: Projection::from_rows(&rows[..marker]).unwrap(),
            complete: true,
            next_advance: None,
        };
        let f = account::read(w.outcome(), &c.config());
        let votes = chains(w.outcome(), kind);
        assert!(attempt(&w, &f, kind, &votes));
        check(&w, c, f, votes)
    }
    fn retained<'a>(f: &'a mut Facts, kind: &str) -> &'a mut Vote {
        if kind == "prepare" {
            &mut f.epochs[0].quorum[0]
        } else {
            f.proposals[0].votes.get_mut(&NodeId(3)).unwrap()
        }
    }

    // Rule: the old vote is in hand at the opening (first.dispatch <= marker).
    // Move the ledger with the chain to isolate this timing check.
    #[test]
    fn a_vote_that_arrives_after_the_opening_is_not_a_retained_vote_even_when_the_ledger_agrees() {
        for kind in ["prepare", "accept"] {
            with(kind, |w, _, mut f, mut votes| {
                let late = w.marker as u64 + 1;
                votes[0].dispatch = late;
                retained(&mut f, kind).dispatch.line = late;
                assert!(!attempt(w, &f, kind, &votes), "{kind}");
            });
        }
    }

    // Rule: authority begins at the FIRST reply to the retransmission
    // (epoch.ready.line == next.dispatch). A ledger that keeps the quorum
    // {3,4} but dates Ready at the reply of 5 describes a tally that was
    // restarted at the Wake.
    #[test]
    fn authority_dated_at_the_second_new_promise_is_a_restarted_tally() {
        with("prepare", |w, _, mut f, votes| {
            assert_eq!(votes[2].voter, NodeId(5));
            f.epochs[0].ready.line = votes[2].dispatch;
            assert_eq!(f.epochs[0].ready.when, votes[2].when);
            assert!(!attempt(w, &f, "prepare", &votes));
        });
    }

    // Rule: the proposal is learned at the FIRST Accepted answering the
    // retransmission (p.learned.line == next.dispatch).
    #[test]
    fn a_proposal_learned_at_the_second_new_accepted_is_a_restarted_tally() {
        with("accept", |w, _, mut f, votes| {
            assert_eq!(votes[2].voter, NodeId(5));
            let p = &mut f.proposals[0];
            let mut site = p.learned.unwrap();
            site.line = votes[2].dispatch;
            p.learned = Some(site);
            assert!(!attempt(w, &f, "accept", &votes));
        });
    }

    // Rule: one retry per phase in the ledger (f.retries after the opening is
    // exactly [due]). The rows are untouched, so only this rule can refuse.
    #[test]
    fn a_second_retry_in_the_ledger_is_not_one_retry_per_phase() {
        for (kind, second) in [("prepare", false), ("accept", true)] {
            with(kind, |w, c, mut f, _| {
                let p = phase(w, c, &f, second).unwrap();
                assert_eq!(p["observation"], "met", "{kind}");
                let mut again = *f.retries.last().unwrap();
                again.line += 1;
                f.retries.push(again);
                let p = phase(w, c, &f, second).unwrap();
                assert_eq!(p["same_attempt"], true, "{kind}");
                assert_eq!(p["observation"], "missed", "{kind}");
            });
        }
    }

    // Rules: each Commit is this work in the ledger (site, ballot, origin).
    // Change the knowledge rows without changing the proposal.
    #[test]
    fn a_commit_the_ledger_ties_to_other_work_is_not_this_knowledge() {
        with("accept", |w, _, f, _| {
            assert_eq!(work(w, &f).0["observation"], "met");
        });
        with("accept", |w, _, mut f, _| {
            f.knowledge[1].origin.client.line += 1;
            let k = work(w, &f).0;
            assert_eq!(k["targets"][1]["certified"], false);
            assert_eq!(k["observation"], "missed");
        });
        with("accept", |w, _, mut f, _| {
            f.knowledge[0].ballot = Ballot(2, NodeId(0));
            assert_eq!(work(w, &f).0["observation"], "missed");
        });
        with("accept", |w, _, mut f, _| {
            f.knowledge[2].at.line += 1;
            assert_eq!(work(w, &f).0["observation"], "missed");
        });
    }

    #[test]
    fn the_retry_wake_cannot_hide_a_prepare_beside_the_accepts() {
        with("accept", |w, _, _, _| {
            let mut rows = w.rows.to_vec();
            let mut extra = sends(&rows, "prepare")[3].clone();
            let wake = rows
                .iter()
                .find(|e| e.what == "dispatch" && e.why == "wake" && e.when == 28)
                .unwrap();
            extra.when = 28;
            extra
                .fields
                .insert("parent_input_id".into(), wake.fields["input_id"].clone());
            // Reader-only edit: put an extra result in the same answer.
            let i = rows
                .iter()
                .position(|r| r.what == "advance" && r.when == 29)
                .unwrap();
            extra.seq = rows[i].seq;
            rows[i] = extra;
            let edited = Window {
                case: w.case,
                rows: &rows,
                marker: w.marker,
                opening: w.opening.clone(),
                complete: true,
                next_advance: None,
            };
            let batch = retry_wake(&edited, 28, "accept");
            assert_eq!(batch["status"], "extra_sends");
            assert_eq!(batch["extra_sends"], json!([i + 1]));
        });
    }

    #[test]
    fn the_second_window_requires_continuity_through_50_not_through_53() -> Result<()> {
        use crate::{Simulator, progress, replay, tape};

        // Extra bench action, not another draw of the supplement. Voter 5
        // has no outstanding duty, so only continuity is at issue.
        let c = cases::cell("P.retry")?;
        for tick in [50, 51, 52] {
            let mut sim = Simulator::timed(
                cases::header(&c.id)?,
                Box::new(io::sink()),
                scenarios::timed_factory,
            )?;
            sim.spawn_all()?;
            for up in [11, 22] {
                sim.crash(NodeId(4))?;
                sim.crash(NodeId(5))?;
                sim.run(up)?;
                sim.recover(NodeId(4))?;
                sim.recover(NodeId(5))?;
                if up == 11 {
                    sim.open_interval(&c.digest)?;
                    sim.run(20)?;
                    sim.client_message(NodeId(0), json!({"type":"propose","value":"v"}))?;
                }
            }
            sim.run(tick)?;
            sim.crash(NodeId(5))?;
            let crash = sim.rows().len();
            sim.run(53)?;
            sim.finalize("horizon")?;
            let t = Tape::read(&tape::encode(sim.rows()))?;
            replay::timed(&t, replay::Mode::Strict, scenarios::timed_factory)?;
            let r = progress::examine(&t)?;
            let p = &r["phase_two"];
            assert_eq!(p["through"], 50);
            assert_eq!(p["host_through"], 53);
            assert_eq!(p["host_boundary"], t.rows.len());
            assert_eq!(p["premises"]["through_line"], t.rows.len());
            assert_eq!(r["supplement"]["verified"], false);
            if tick == 50 {
                assert_eq!(p["premises"]["status"], "failed");
                assert_eq!(
                    p["premises"]["failures"],
                    json!([{"kind":"continuity","action":"crash","node":5,"line":crash}])
                );
                assert_eq!(r["verdict"], "no_conclusion");
            } else {
                assert_eq!(p["premises"]["status"], "established", "crash at {tick}");
                assert_eq!(r["verdict"], "setup_not_reached");
            }
        }
        Ok(())
    }

    #[test]
    fn same_tick_backlog_is_not_a_zero_latency_host_obligation() {
        // Host-only fixture: take a boundary just after two actual
        // Sends. Their deliveries are on the very next advance.
        with("prepare", |w, c, _, _| {
            let mut case = contract(c);
            case.s = 17;
            case.horizon = 19;
            let marker = w.rows.partition_point(|r| r.when <= case.s);
            let opening = Projection::from_rows(&w.rows[..marker]).unwrap();
            assert_eq!(opening.pending.len(), 2);
            let window = Window {
                case: &case,
                rows: w.rows,
                marker,
                opening,
                complete: true,
                next_advance: None,
            };
            let voters = c.config().acceptors;
            let physical = host::measure_from_empty(&window, &voters, 19).unwrap();
            assert_eq!(physical["status"], "established");
            let debt: Vec<_> = physical["deliveries"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|d| d["admitted_at_open"] == true)
                .collect();
            assert_eq!(debt.len(), 2);
            assert!(debt.iter().all(|d| d["received_at"] == 18 && d["by"] == 20));
            // Not the declared empty opening: it still cannot pass.
            let facts = account::read(window.outcome(), &c.config());
            let report = phase(&window, c, &facts, false).unwrap();
            assert_eq!(report["setup"]["empty_backlog"], false);
            assert_eq!(report["setup"]["status"], "setup_not_reached");
        });
    }
}
