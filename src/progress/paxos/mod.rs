//! Independent bounded claims over the timed Paxos ledger. A declared
//! winner is a trace assertion, never an eligibility predicate.
mod churn;
mod controls;
mod exhaustion;
mod heal;
mod immediate;
mod retry;
mod returning;
mod setup;
mod split;
#[cfg(test)]
mod tests;
use super::{Case, Window, conclusion, host, line};
use crate::paxos_time::{
    cases::{self, Cell},
    wire::Ballot,
};
use crate::timed_paxos_account::{self as account, Epoch, Facts, Site};
use crate::{
    NodeId, Result, Slot,
    projection::{Projection, Tape},
    tape::Header,
};
use serde_json::{Value, json};
use std::collections::BTreeSet;

fn contract(c: &Cell) -> Case {
    let members = c.members();
    let live = if c.id == cases::AVAILABILITY {
        vec![NodeId(0)]
    } else if c.cold() || c.returning() || c.retry() {
        members.clone()
    } else if c.dead() {
        (2..=5).map(NodeId).collect()
    } else {
        let excluded = if c.hidden() || c.nack_first() || c.delayed() || c.exhaustion() {
            NodeId(2)
        } else {
            NodeId(0)
        };
        members.iter().copied().filter(|n| *n != excluded).collect()
    };
    Case {
        id: c.id.clone(),
        contract: cases::ALGORITHM,
        s: c.s,
        drain: c.drain,
        members,
        live,
        pause: if c.race() {
            churn::pause(c)
        } else {
            (c.script["pause"] == 0).then_some((NodeId(0), 8, 9))
        },
        link: 3,
        wake_lateness: 1,
        tail: c.tail,
        acquire_by: c.expect["acquisition"].as_u64().unwrap_or(c.horizon),
        maintain: true,
        max_gap: 5,
        horizon: c.horizon,
        work: None,
        controls: vec![],
    }
}
fn live(w: &Window, s: Site) -> bool {
    w.case.live.contains(&s.node)
        && w.opening
            .clocks
            .get(&s.node)
            .is_some_and(|l| l.incarnation == s.life)
}
// Sends to configured peers, not just survivors. Receipt debts belong to
// the host measurement. End coverage includes the final partial period.
fn coverage(e: &Epoch, c: &Cell, end: u64) -> (bool, Value) {
    let mut all = true;
    let mut peers = vec![];
    for peer in c
        .config()
        .proposers
        .into_iter()
        .filter(|&n| n != e.ready.node)
    {
        let sent: Vec<_> = e
            .beats
            .iter()
            .filter(|(n, s)| *n == peer && s.when <= end)
            .map(|(_, s)| s)
            .collect();
        let first = sent.first().is_some_and(|s| {
            s.input == e.ready.input && s.life == e.ready.life && s.when == e.ready.when
        });
        let gap = sent
            .windows(2)
            .map(|p| p[1].when - p[0].when)
            .max()
            .unwrap_or(0);
        let tail = sent.last().map(|s| end - s.when);
        let ok = first && gap <= 5 && tail.is_some_and(|d| d <= 5);
        all &= ok;
        peers.push(json!({"peer":peer,"first_dispatch":first,"max_gap":gap,"end_gap":tail,"ok":ok,"sends":sent}));
    }
    (all, json!(peers))
}
fn authority<'a>(w: &Window, c: &Cell, f: &'a Facts) -> (Value, Option<&'a Epoch>) {
    let mut sustained = Vec::new();
    let mut open_ready = Vec::new();
    let mut candidates = Vec::new();
    for e in f.epochs.iter().filter(|e| e.ready.line > w.marker as u64) {
        // Count all locally open epochs before filtering for eligibility.
        // Otherwise the highest ballot would be unique by construction.
        if c.race() && !churn::retired(e) {
            open_ready.push(e.ready);
        }
        let (serving, peers) = coverage(e, c, w.case.horizon);
        let mut eligible = live(w, e.ready)
            && e.reservation.life == e.ready.life
            && e.reservation.line > w.marker as u64
            && c.config().proposers.contains(&e.ready.node);
        let lost = e.preemption.is_some() || e.blocking.is_some() || e.death.is_some();
        let timely = e.ready.when <= w.case.acquire_by;
        let mut continuous = serving && !lost;
        let mut candidate = json!({"epoch":e,"timely":timely,"service":peers});
        if c.race() || c.returning() || c.healing() {
            let fresh = churn::fresh_quorum(w, f, e);
            let higher = f.reservations.iter().find(|(b, _)| *b > e.ballot);
            eligible &= fresh && !lost && higher.is_none();
            continuous &= higher.is_none();
            candidate["fresh_quorum"] = json!(fresh);
            candidate["superseding"] = json!(higher);
        }
        if eligible && continuous {
            sustained.push(e);
        }
        candidate["eligible"] = json!(eligible);
        candidate["continuous"] = json!(continuous);
        candidates.push(candidate);
    }
    // Uniqueness is about service through the horizon, not which Ready
    // appeared first. A later rival cannot be ignored by the deadline.
    let final_service = match sustained.as_slice() {
        [e] if (!c.race() || open_ready.len() == 1)
            && f.fault.is_none()
            && w.boundary(w.case.horizon).is_some() =>
        {
            Some(*e)
        }
        _ => None,
    };
    let winner = final_service.filter(|e| e.ready.when <= w.case.acquire_by);
    let observation = if winner.is_some() {
        "met"
    } else if w.boundary(w.case.horizon).is_none() {
        "incomplete"
    } else {
        "missed"
    };
    if c.returning() && !c.high_return() {
        // No new authority is owed. Keep any fresh candidates visible;
        // the old owner never enters this list.
        return (
            json!({"observation":"not_requested","candidates":candidates,
            "winner":null,"ballot":null,"by":null,"deadline_boundary":null,
            "horizon_boundary":w.boundary(w.case.horizon)}),
            None,
        );
    }
    let mut report = json!({"observation":observation,"candidates":candidates,"winner":winner.map(|e|e.ready),"ballot":winner.map(|e|e.ballot),
        "by":w.case.acquire_by,"deadline_boundary":w.boundary(w.case.acquire_by),"horizon_boundary":w.boundary(w.case.horizon)});
    if c.race() {
        report["open_ready"] = json!(open_ready);
    }
    if c.immediate() {
        // Keep a late sustained owner visible without extending the bound.
        report["sustained"] = json!(final_service.map(|e| e.ready));
    }
    (report, winner)
}
fn work(w: &Window, c: &Cell, f: &Facts) -> (Value, Value) {
    let by = c.expect["knowledge"].as_u64();
    let marker = w.marker as u64;
    let sealed = w.boundary(w.case.horizon).is_some()
        && (f.fault.is_none() || (c.cold() && controls::silent(w)));
    let mut items = vec![];
    let mut open = vec![];
    let mut met = true;
    let mut demanded = vec![];
    if c.orphan() {
        demanded.push((0, 0, "v"));
    } else if c.sparse() {
        demanded.push((3, 3, "x3"));
        if c.id == cases::QUEUE {
            demanded.extend([(4, 4, "x3"), (5, 5, "y"), (6, 6, "x3")]);
        }
    }
    let mut historical = vec![];
    for p in &f.proposals {
        if p.issued.line < marker && p.learned.is_none() {
            historical.push(json!({"issued":p.issued,"slot":p.slot,"origin":p.origin.client,"ballot":p.ballot,"support":p.supports}));
        }
    }
    for (ordinal, slot, value) in demanded {
        let source = f
            .clients
            .get(ordinal)
            .filter(|o| o.value == value && (o.client.line < marker) == (slot <= 3));
        let mut targets = vec![];
        let mut missing = vec![];
        for n in c
            .config()
            .learners
            .into_iter()
            .filter(|n| w.case.live.contains(n))
        {
            let known = f.knowledge.iter().find(|k| {
                k.at.node == n
                    && live(w, k.at)
                    && k.at.line > marker
                    && k.slot == Slot(slot)
                    && source
                        .is_some_and(|o| o.client == k.origin.client && o.value == k.origin.value)
            });
            if known.is_none() {
                missing.push(n);
            }
            if known.is_none_or(|k| Some(k.at.when) > by) {
                met = false;
            }
            targets.push(json!({"target":n,"life":w.opening.clocks.get(&n).map(|l|l.incarnation),"commit":known}));
        }
        let attempts: Vec<_> = f
            .proposals
            .iter()
            .filter(|p| {
                p.issued.line > marker
                    && p.slot == Slot(slot)
                    && source.is_some_and(|o| o.client == p.origin.client)
            })
            .collect();
        let resolved = attempts.iter().any(|p| {
            p.learned.is_some() && !p.sends.is_empty() && p.adopted_from.is_some() == (slot <= 3)
        });
        if !missing.is_empty() || !resolved {
            met = false;
            open.push(json!({"slot":slot,"ordinal":ordinal+1,"origin":source,"missing":missing,"resolved":resolved}));
        }
        items.push(json!({"slot":slot,"external_ordinal":ordinal+1,"origin":source,"attempts":attempts,"targets":targets}));
    }
    let observation = if by.is_none() {
        "not_requested"
    } else if met {
        "met"
    } else if by.and_then(|t| w.boundary(t)).is_some() {
        "missed"
    } else {
        "incomplete"
    };
    let status = if !sealed {
        "not_established"
    } else if open.is_empty() {
        "none"
    } else {
        "pending"
    };
    (
        json!({"observation":observation,"by":by,"items":items,"deadline_boundary":by.and_then(|t|w.boundary(t))}),
        json!({"status":status,"pending":open,"historical_attempts":historical,"horizon_boundary":w.boundary(w.case.horizon)}),
    )
}

fn trace(w: &Window, c: &Cell, f: &Facts, winner: Option<&Epoch>) -> Value {
    if c.race() {
        return churn::trace(w, c, f, winner);
    }
    if c.returning() {
        return returning::trace(w, c, f, winner);
    }
    if c.control() {
        return controls::trace(w, c, f);
    }
    let owner = NodeId(c.script["owner"].as_i64().unwrap() as i32);
    let rank = c
        .config()
        .proposers
        .iter()
        .position(|&n| n == owner)
        .unwrap() as u64;
    let h = usize::from(c.hidden()) + usize::from(c.hidden_two());
    let bound = w.case.s + w.case.drain + (1 + h as u64) * (10 + 11 * rank + 6);
    let marker = w.marker as u64;
    let launches: Vec<_> = f
        .reservations
        .iter()
        .filter(|(_, s)| s.line > marker)
        .collect();
    let losses: Vec<_> = f.preemptions.iter().filter(|s| s.line > marker).collect();
    let named = winner.is_some_and(|e| e.ready.node == owner);
    let order = c.nack_first().then(|| split::nack_order(w, f));
    let (charged, budget) = if let Some(ref order) = order {
        // Two simultaneous first launches, not a retry allowance.
        let charged = order["checked"] == true;
        (charged, charged && launches.len() == 2 && losses.len() == 1)
    } else {
        let charged = split::charged(w, c, f, &losses);
        let within = charged
            && !launches.is_empty()
            && launches.len() <= 1 + h
            && losses.len() <= h
            && launches.len() == losses.len() + 1
            && launches.iter().all(|(_, s)| s.node == owner)
            && losses.iter().enumerate().all(|(i, s)| {
                s.node == owner && launches[i].1.line < s.line && s.line < launches[i + 1].1.line
            });
        (charged, within)
    };
    let arithmetic = c.t0 == c.s + c.drain
        && w.case.acquire_by == bound
        && c.expect["knowledge"]
            .as_u64()
            .is_none_or(|t| t == bound + 9);
    let gaps = !c.sparse()
        || (!f
            .proposals
            .iter()
            .any(|p| p.slot.0 < 3 && !p.supports.is_empty())
            && !f.knowledge.iter().any(|k| k.slot.0 < 3));
    let ok = f.fault.is_none() && named && budget && gaps && arithmetic && f.retries.is_empty();
    let mut result = json!({"status":if ok{"met"}else{"missed"},"fault":f.fault,"named_owner":owner,"owner_matches":named,"rank":rank,"hidden":h,"bound":bound,
        "arithmetic":arithmetic,"launch_budget":budget,"charged":charged,"reservations":launches,"local_preemptions":losses,"retries":f.retries,"sparse_gaps":gaps});
    if let Some(order) = order {
        result["arrival_order"] = order;
    }
    if !c.orphan() && !c.sparse() {
        if !f.clients.is_empty() || !f.proposals.is_empty() || !f.knowledge.is_empty() {
            result["status"] = json!("missed");
        }
        if c.cold() {
            controls::cold_wake(w, &mut result);
        }
    }
    result
}

pub(super) fn examine(t: &Tape, h: &Header) -> Result<Value> {
    let c = account::declaration(h)?;
    let mut case = contract(c);
    let mut r = json!({"version":"multi-paxos-time-progress/1","case":c,"case_sha256":c.digest,"source_sha256":t.sha256,
        "line_numbers":"one-based","strict_replay":"separate","scope":if c.id==cases::QUEUE{"non_credit"}else if c.control() || c.returning() || c.retry() || c.healing() || c.exhaustion() {"supplement"}else{"matrix"},"verdict":"not_established"});
    let Some(marker) = t.projection.interval else {
        for k in ["setup", "premises", "open_work", "trace"] {
            r[k] = json!({"status":"not_established"});
        }
        for k in ["acquisition", "knowledge"] {
            r[k] = json!({"observation":"incomplete","conclusion":"not_established"});
        }
        return Ok(r);
    };
    let at = &t.rows[marker - 1];
    if c.dead() {
        let Some(anchor) = split::anchor(&mut case, &t.rows[..marker - 1])? else {
            r["setup"] = json!({"status":"setup_not_reached","reason":"missing campaign cut of 1","marker":marker});
            for k in ["premises", "trace", "open_work"] {
                r[k] = json!({"status":"not_established"});
            }
            for k in ["acquisition", "knowledge"] {
                r[k] = json!({"observation":"incomplete","conclusion":"not_established"});
            }
            r["verdict"] = json!("setup_not_reached");
            return Ok(r);
        };
        r["anchor"] = anchor;
    }
    if at.when != case.s || at.fields["case_sha256"] != c.digest {
        return Err("wrong timed Paxos opening or digest".into());
    }
    let end = case
        .horizon
        .checked_add(case.tail)
        .ok_or("host tail overflow")?;
    let n = t.rows.partition_point(|r| r.when <= end);
    let last = &t.rows[n - 1];
    let complete = n < t.rows.len()
        || (last.when == end && last.what == "finalize" && last.fields["reason"] == "horizon");
    let w = Window {
        case: &case,
        rows: &t.rows[..n],
        marker,
        opening: Projection::from_rows(&t.rows[..marker - 1])?,
        complete,
        next_advance: t.rows.get(n).map(line),
    };
    r["interval"] = json!({"marker":marker,"drain_by":case.s+case.drain,"outcomes_through":case.horizon,"host_through":end,
        "host_boundary":w.boundary(end),"observation_complete":complete});
    if c.retry() {
        return retry::assess(w, c, r);
    }
    if c.healing() {
        return heal::assess(w, c, r);
    }
    if c.exhaustion() {
        return exhaustion::assess(w, c, r);
    }
    assess(w, c, r)
}

fn assess(w: Window<'_>, c: &Cell, mut r: Value) -> Result<Value> {
    let complete = w.complete;
    let cfg = c.config();
    let premises = host::measure_for(&w, &cfg.acceptors)?;
    let f = account::read(w.outcome(), &cfg);
    let setup = setup::inspect(&w, c, &f);
    let (mut acquisition, winner) = authority(&w, c, &f);
    let (mut knowledge, open) = work(&w, c, &f);
    let trace = trace(&w, c, &f, winner);
    let stop = w
        .rows
        .iter()
        .find(|x| x.what == "result" && x.fields["outcome"] == "refused");
    if let Some(x) = stop {
        r["stop"] = json!({"line":line(x),"effect":x.why,"reason":x.fields["reason"]});
    }
    for part in [&mut acquisition, &mut knowledge] {
        part["conclusion"] = json!(conclusion(
            premises["status"].as_str().unwrap(),
            setup["status"].as_str().unwrap(),
            part["observation"].as_str().unwrap(),
            stop.is_some(),
            false
        ));
    }
    r["verdict"] = json!(if stop.is_some() {
        "stopped_by_inhabitant"
    } else if premises["status"] == "failed" {
        "no_conclusion"
    } else if !complete {
        "not_established"
    } else if setup["status"] != "established" {
        "setup_not_reached"
    } else if c.returning() {
        "not_established" // Check the specific obligation below.
    } else if c.immediate() {
        // Only diagnose can count this control. A wrong timer dialect or
        // an unchecked suffix cannot stand in for an acquisition miss.
        "not_established"
    } else if obligations_met(&acquisition, &knowledge, &open, &trace) {
        "satisfied"
    } else {
        "outcome_miss"
    });
    r["setup"] = setup;
    r["premises"] = premises;
    r["acquisition"] = acquisition;
    r["knowledge"] = knowledge;
    r["open_work"] = open;
    r["trace"] = trace;
    if c.control() {
        controls::check(&w, c, &mut r);
    }
    if c.returning() {
        returning::check(&w, c, &f, &mut r);
    }
    if c.immediate() {
        immediate::diagnose(&w, &f, &mut r);
    }
    Ok(r)
}

fn obligations_met(acquisition: &Value, knowledge: &Value, open: &Value, trace: &Value) -> bool {
    acquisition["conclusion"] == "satisfied"
        && (knowledge["conclusion"] == "satisfied" || knowledge["conclusion"] == "not_requested")
        && open["status"] == "none"
        && trace["status"] == "met"
}
