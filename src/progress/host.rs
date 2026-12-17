//! The host owes delivery only for admitted messages, and wake service
//! only for published deadlines. This pass never decodes a payload.
use super::{Window, fulfilled, line};
use crate::projection::Projection;
use crate::{MessageId, NodeId, Result};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn measure(w: &Window) -> Result<Value> {
    measure_for(w, &w.case.members)
}

// Proposer and learner lives still owe delivery and Wake service. Only
// acceptors count toward the quorum availability premise.
pub(super) fn measure_for(w: &Window, voters: &[NodeId]) -> Result<Value> {
    measure_window(w, voters, Opening::Drain, u64::MAX)
}

enum Opening {
    Drain,
    // The reader separately requires an empty opening. In particular,
    // traffic generated on the opening tick cannot be due that same tick.
    Empty,
}

// As with the empty openings, separate the period of membership
// from observation of deliveries owed at its end. Keep the old drain.
pub(super) fn measure_with_tail(w: &Window, voters: &[NodeId]) -> Result<Value> {
    measure_window(w, voters, Opening::Drain, w.case.horizon)
}

// A declared outage can start after the first horizon while its last
// deliveries are still under observation. Continue checking every debt;
// only the continuity of membership ends at the declared boundary.
pub(super) fn measure_from_empty(
    w: &Window,
    voters: &[NodeId],
    membership_through: u64,
) -> Result<Value> {
    measure_window(w, voters, Opening::Empty, membership_through)
}

fn measure_window(
    w: &Window,
    voters: &[NodeId],
    opening: Opening,
    membership_through: u64,
) -> Result<Value> {
    let c = w.case;
    let mut failed = Vec::new();
    let mut witnesses = Vec::new();
    let mut registrations = BTreeMap::new();
    let mut overdue = BTreeSet::new();
    let mut receipts = BTreeMap::new();
    // The last control on an edge wins. The release tick is exclusive.
    // An edge can withhold traffic only at a frozen advance, never in
    // the gap between two bench actions.
    let mut holds = BTreeMap::new();
    let mut issued = Vec::new();
    let mut p = Projection::default();
    let mut pause = None;
    let mut starts = 0;
    let mut wakes = 0;
    if voters.iter().filter(|n| c.live.contains(n)).count() * 2 <= voters.len() {
        failed.push(json!({"kind":"no_majority","line":w.marker,"members":voters,"live":c.live}));
    }
    for node in &c.live {
        match w.opening.clocks.get(node) {
            Some(life) if !life.paused => witnesses
                .push(json!({"node":node,"incarnation":life.incarnation,
                "construction":w.opening.lifetimes[node].last().unwrap().start_line})),
            _ => failed.push(json!({"kind":"unavailable_at_open","node":node,"line":w.marker})),
        }
    }
    for r in w.rows {
        let at = line(r);
        let inside = at > w.marker as u64;
        let live = |id: &NodeId| c.live.contains(id);
        // Each new advance seals the previous step. An unconsumed registration
        // can be overdue while paused. A superseding message can retire it.
        if inside
            && (r.what == "advance" || (r.what == "finalize" && r.fields["reason"] == "horizon"))
        {
            for (&node, clock) in &p.clocks {
                if !live(&node) {
                    continue;
                }
                if let Some(time) = clock.registration {
                    let due = time.0.checked_sub(clock.offset).ok_or("bad registration")?;
                    if due <= c.horizon
                        && p.tick >= due.saturating_add(c.wake_lateness)
                        && overdue.insert((node, time))
                    {
                        failed.push(
                            json!({"kind":"wake_service","node":node,"due":due,"line":at,
                            "registration":registrations.get(&node)}),
                        );
                    }
                }
            }
        }
        if r.what == "advance"
            && inside
            && let Some((node, _, until)) = c.pause
            && r.when > until
            && p.clocks.get(&node).is_some_and(|clock| clock.paused)
            && !failed.iter().any(|f| f["kind"] == "excess_pause")
        {
            failed.push(json!({"kind":"excess_pause","node":node,"line":at}));
        }
        // Charge the control at its own tick. The next advance, even
        // in the tail, tells whether it took effect. Later controls can
        // still delay a receipt owed for a Send through the horizon.
        if r.what == "partition" && r.when <= c.horizon {
            let from = r.get::<NodeId>("from")?;
            let to = r.get::<NodeId>("to")?;
            if live(&from) && live(&to) {
                holds.insert((from, to), (at, r.get::<u64>("until")?));
            }
        }
        if inside && r.what == "advance" {
            for ((from, to), (source, until)) in std::mem::take(&mut holds) {
                if until > r.when {
                    failed.push(json!({"kind":"directed_link","from":from,"to":to,
                        "until":until,"line":source,"blocked_advance":at}));
                }
            }
        }
        if inside
            && r.when <= membership_through
            && matches!(
                r.what.as_str(),
                "pause" | "resume" | "crash" | "recover" | "spawn"
            )
        {
            let node = r.get("node")?;
            if live(&node) {
                match (r.what.as_str(), c.pause) {
                    ("pause", Some((target, start, _)))
                        if node == target && r.when == start && pause.is_none() =>
                    {
                        pause = Some((at, None))
                    }
                    ("resume", Some((target, _, until)))
                        if node == target
                            && r.when == until
                            && pause.is_some_and(|(_, b)| b.is_none()) =>
                    {
                        pause = Some((pause.unwrap().0, Some(at)));
                    }
                    _ => failed
                        .push(json!({"kind":"continuity","action":r.what,"node":node,"line":at})),
                }
            }
        }
        if fulfilled(r, "schedule") {
            registrations.insert(r.get::<NodeId>("node")?, at);
        }
        if r.what == "dispatch" && r.why == "start" {
            starts += 1;
        }
        if inside && r.what == "dispatch" && r.why == "wake" {
            let node = r.get::<NodeId>("to")?;
            if live(&node) && r.when <= c.horizon + c.wake_lateness {
                wakes += 1;
            }
        }
        if fulfilled(r, "send") && r.when <= c.horizon {
            let e = r.send_envelope()?;
            if live(&e.to) {
                issued.push((at, e));
            }
        }
        if matches!(r.what.as_str(), "dispatch" | "drop") && r.why == "message" {
            receipts.insert(r.get::<MessageId>("message_id")?, r);
        }
        p.apply(r)?;
    }
    if c.pause.is_some() && w.complete && !matches!(pause, Some((_, Some(_)))) {
        failed.push(json!({"kind":"pause_shape","line":w.rows.len()}));
    }
    let mut deliveries = Vec::new();
    for (send, e) in issued {
        let old = send < w.marker as u64;
        let receipt = receipts.get(&e.message_id).copied();
        if old && receipt.is_some_and(|r| line(r) < w.marker as u64) {
            continue;
        }
        // A pre-boundary Send at s makes the empty opening impossible,
        // not the host late. Still check actual delivery and its bound.
        let admitted_at_open =
            old && matches!(opening, Opening::Empty) && c.drain == 0 && e.send_tick == c.s;
        let by = if old && !admitted_at_open {
            c.s + c.drain
        } else {
            e.send_tick + c.link
        };
        let mut fact = json!({"send":send,"message_id":e.message_id,"from":e.from,"to":e.to,
            "old":old,"by":by,"receipt":receipt.map(line),"received_at":receipt.map(|r|r.when)});
        if admitted_at_open {
            fact["admitted_at_open"] = json!(true);
        }
        if !old && !c.live.contains(&e.from) {
            // The excluded process must be silent toward the live set.
            // Holding its traffic beyond the tail does not make it silent.
            fact["by"] = Value::Null;
            failed.push(json!({"kind":"outside_interference","evidence":fact}));
            continue;
        }
        let missed = match receipt {
            Some(r) => r.what != "dispatch" || r.when > by || r.when <= e.send_tick,
            None => w.boundary(by).is_some(),
        };
        if missed {
            fact["deadline_evidence"] = json!(w.boundary(by).unwrap_or(w.rows.len() as u64));
            failed.push(json!({"kind":if old && !admitted_at_open {"opening_drain"} else {"delivery"},"evidence":fact}));
        }
        deliveries.push(fact);
    }
    Ok(
        json!({"status":if !failed.is_empty(){"failed"}else if w.complete{"established"}else{"not_established"},
        "opening":w.marker,"through_line":w.rows.len(),"live":witnesses,
        "projection_checks":["immediate_start","frozen_dispatch","wake_order","serial_drain"],
        "starts":starts,"wakes":wakes,"pause_lines":pause,"deliveries":deliveries,"failures":failed}),
    )
}
