//! Healing is not acquisition across a partition. First prove exactly
//! what was in hand when the links opened. The separate learner case
//! starts its progress claim only when the old owner dies.
mod release;
#[cfg(test)]
mod tests;

use super::*;
use crate::paxos_time::wire::Message;
use crate::progress::fulfilled;
use crate::tape::Event;
use crate::timed_paxos_account::{Packet, Proposal};
use crate::{Incarnation, MessageId};

const OLD: Ballot = Ballot(1, NodeId(0));
const OTHER: Ballot = Ballot(1, NodeId(1));
const NEW: Ballot = Ballot(2, NodeId(0));

fn epoch(f: &Facts, ballot: Ballot) -> Option<&Epoch> {
    f.epochs.iter().find(|e| e.ballot == ballot)
}
fn proposal(f: &Facts, ballot: Ballot) -> Option<&Proposal> {
    f.proposals
        .iter()
        .find(|p| p.ballot == ballot && p.slot == Slot(0))
}

fn controls(w: &Window, c: &Cell) -> Value {
    let mut expected: Vec<_> = (0..6).map(|n| json!([0, "spawn", n])).collect();
    expected.push(json!([0, "crash", 2, null]));
    if c.delayed() {
        for (a, b) in [(0, 1), (1, 0), (5, 0)] {
            expected.push(json!([0, "partition", a, b, 35]));
        }
        expected.extend([
            json!([12,"external",0,{"type":"propose","value":"old"}]),
            json!([21,"external",0,{"type":"propose","value":"interrupted"}]),
        ]);
    } else {
        expected.extend([
            json!([12,"external",0,{"type":"propose","value":"v"}]),
            json!([20, "recover", 2]),
            json!([40, "crash", 0, null]),
        ]);
    }
    expected.push(json!([c.s, "interval"]));
    let actions: Vec<_> = w
        .rows
        .iter()
        .filter_map(|r| {
            let action = if r.what == "partition" {
                json!([
                    r.when,
                    "partition",
                    r.fields["from"],
                    r.fields["to"],
                    r.fields["until"]
                ])
            } else {
                setup::control(r)?
            };
            Some(json!({"line":line(r),"action":action}))
        })
        .collect();
    let matched = actions.iter().map(|a| &a["action"]).eq(&expected)
        && w.rows
            .iter()
            .all(|r| !fulfilled(r, "send") || r.fields["delay"] == 1);
    json!({"matched":matched,"controls":actions,"marker":w.marker})
}

// A new owner must name a reported durable acceptance, not just issue
// another proposal containing equal JSON. Its first quorum fixes adoption.
fn adopted(f: &Facts, old: Ballot, new: Ballot) -> bool {
    let (Some(src), Some(dst), Some(e)) = (proposal(f, old), proposal(f, new), epoch(f, new))
    else {
        return false;
    };
    let Some(save) = dst.adopted_from else {
        return false;
    };
    // Learning this slot earlier does not let the new owner skip
    // Phase 2 or send Chosen from the Ready turn.
    let issued = dst.sends.len() == 3
        && dst.sends.iter().zip(3..=5).all(|(s, n)| {
            s.input == e.ready.input
                && s.node == e.ready.node
                && s.life == e.ready.life
                && f.packets.values().any(|p| {
                    p.send == *s
                        && p.to == NodeId(n)
                        && p.backing == Some(e.reservation)
                        && p.message
                            == Message::Accept {
                                ballot: new,
                                slot: dst.slot,
                                value: dst.origin.value.clone(),
                            }
                })
        });
    issued && dst.issued == e.ready
        && dst.origin.client == src.origin.client
        && dst.origin.value == src.origin.value
        && src.supports.contains(&save)
        && e.quorum.iter().any(|vote| {
            vote.backing.node == save.node && vote.backing.life == save.life
                && save.line < vote.reply_send.line
                && f.packets.values().any(|p| p.send==vote.reply_send
                    && p.delivered==Some(vote.dispatch)
                    && matches!(&p.message, Message::Promise{ballot,accepted,..}
                        if *ballot==new && accepted.iter().any(|a| a.slot==src.slot && a.ballot==old && a.value==src.origin.value)))
        })
}

// Tie the two Accepted voters back to this ballot's Sends and durable
// supports. In particular a stale vote can move the completing input
// from 4 to 3 without changing the completion tick or value.
fn learned(f: &Facts, ballot: Ballot) -> bool {
    let Some(p) = proposal(f, ballot) else {
        return false;
    };
    let (Some(a), Some(b)) = (p.votes.get(&NodeId(3)), p.votes.get(&NodeId(4))) else {
        return false;
    };
    p.votes.len() == 2
        && p.learned == Some(b.dispatch)
        && a.dispatch.line < b.dispatch.line
        && [(3, a), (4, b)].iter().all(|&(n, v)| {
            v.backing.node == NodeId(n)
                && p.supports.contains(&v.backing)
                && p.sends.contains(&v.request_send)
                && f.packets.values().any(|q| {
                    q.send == v.reply_send
                        && q.backing == Some(v.backing)
                        && q.delivered == Some(v.dispatch)
                        && matches!(&q.message, Message::Accepted{ballot:b,slot,value}
                        if *b==ballot && *slot==p.slot && *value==p.origin.value)
                        && q.responding_to
                            .and_then(|id| f.packets.get(&id))
                            .is_some_and(|r| r.send == v.request_send)
                })
        })
}

fn chosen(f: &Facts, ballot: Ballot, n: i32) -> Option<&Packet> {
    let p = proposal(f, ballot)?;
    let at = p.learned?;
    f.packets.values().find(|q| {
        q.to == NodeId(n)
            && q.backing == Some(at)
            && (q.send.node, q.send.life, q.send.input) == (at.node, at.life, at.input)
            && matches!(&q.message,Message::Chosen{ballot:b,slot,value}
            if *b==ballot && *slot==p.slot && *value==p.origin.value)
    })
}

fn broadcast(f: &Facts, ballot: Ballot) -> bool {
    let mut sends = Vec::new();
    for n in 0..3 {
        let Some(q) = chosen(f, ballot, n) else {
            return false;
        };
        sends.push(q.send.line);
    }
    sends.windows(2).all(|p| p[0] < p[1])
}

// In both histories proposals run in issue order, without a retry.
// Check the entire wire, not just the packets cited by the account:
// a late Promise or heartbeat could repeat a perfectly good batch.
fn batch_error(rows: &[Event], f: &Facts) -> Option<Value> {
    let mut sends = rows.iter().filter(|r| {
        fulfilled(r, "send")
            && matches!(
                r.fields["message"]["type"].as_str(),
                Some("accept" | "chosen")
            )
    });
    for p in &f.proposals {
        for (kind, turn, targets) in [
            ("accept", Some(p.issued), 3..=5),
            ("chosen", p.learned, 0..=2),
        ] {
            let Some(at) = turn else { continue };
            let message =
                json!({"type":kind,"ballot":p.ballot,"slot":p.slot,"value":p.origin.value});
            for to in targets {
                let row = sends.next();
                if !row.is_some_and(|r| {
                    r.when == at.when
                        && r.fields["parent_input_id"] == at.input.0
                        && r.fields["node"] == at.node.0
                        && r.fields["incarnation"] == at.life.0
                        && r.fields["to"] == to
                        && r.fields["message"] == message
                }) {
                    return Some(json!({"expected":{"turn":at,"message":message,"to":to},
                        "found":row.map(line)}));
                }
            }
        }
    }
    sends
        .next()
        .map(|r| json!({"expected":null,"found":line(r)}))
}

// Show the old Commit, the actual loss on the wire and the absence
// of a catch-up campaign through 40. A start alone cannot teach v.
fn absent(w: &Window, c: &Cell, f: &Facts) -> Value {
    let dropped = chosen(f, OLD, 2);
    let drop_line = dropped.and_then(|p| p.dropped);
    let lost = drop_line
        .and_then(|n| w.rows.get(n as usize - 1))
        .is_some_and(|r| {
            r.what == "drop"
                && r.when == 15
                && r.fields["reason"] == "crashed_recipient"
                && dropped.is_some_and(|p| p.send.when == 14 && p.delivered.is_none())
        });
    let old = epoch(f, OLD);
    let serving = old.is_some_and(|e| {
        e.ready.when == 11
            && e.death == Some(w.marker as u64 - 1)
            && e.blocking.is_none()
            && e.preemption.is_none()
            && churn::fresh_quorum(w, f, e)
            && coverage(e, c, 40).0
    });
    let contacts: Vec<_> = [1, 2]
        .into_iter()
        .filter_map(|n| {
            let (packet, at) = f
                .packets
                .values()
                .filter_map(|p| {
                    let d = p.delivered?;
                    (p.message == Message::Heartbeat { ballot: OLD }
                        && p.to == NodeId(n)
                        && live(w, d)
                        && old.is_some_and(|e| {
                            e.beats.contains(&(p.to, p.send)) && p.backing == Some(e.reservation)
                        }))
                    .then_some((p, d))
                })
                .max_by_key(|(_, s)| s.line)?;
            (packet.send.when == 39 && at.when == 40)
                .then_some(json!({"send":packet.send,"dispatch":at}))
        })
        .collect();
    let early: Vec<_> = w.rows[..w.marker]
        .iter()
        .filter(|r| fulfilled(r, "commit") && r.fields["node"] == 2)
        .map(line)
        .collect();
    let missing = early.is_empty() && !f.knowledge.iter().any(|k| k.at.node == NodeId(2));
    let without_campaign = f.reservations.len() == 1 && f.reservations[0].0 == OLD;
    let checked = lost
        && serving
        && contacts.len() == 2
        && missing
        && without_campaign
        && learned(f, OLD)
        && w.opening.incarnations.get(&NodeId(2)) == Some(&Incarnation(1));
    let mut report = json!({"checked":checked,"through":40,"lost_chosen":dropped,"drop":drop_line,"leader":old,
        "contacts":contacts,"no_commit_at_2":missing,"no_new_campaign":without_campaign,
        "learned":f.knowledge,"boundary":w.marker});
    if !early.is_empty() {
        report["early_commits"] = json!(early);
    }
    report
}

fn catch_up(w: &Window, f: &Facts) -> (Value, Value) {
    let mut targets = vec![];
    let mut missing = vec![];
    let mut timely = true;
    let client = f.clients.first();
    for (n, ballot, life) in [(1, OLD, 0), (2, OTHER, 1)] {
        let chosen = chosen(f, ballot, n);
        let receipt = chosen.and_then(|q| q.delivered);
        let mut entries = f.knowledge.iter().filter(|k| {
            k.at.node == NodeId(n) && k.at.life == Incarnation(life) && k.slot == Slot(0)
        });
        let k = entries.next().filter(|k| {
            entries.next().is_none()
                && live(w, k.at)
                && k.ballot == ballot
                && client.is_some_and(|o| {
                    o.client == k.origin.client && o.value == "v" && k.origin.value == "v"
                })
                && receipt.is_some_and(|d| {
                    (d.node, d.life, d.input) == (k.at.node, k.at.life, k.at.input)
                        && d.line < k.at.line
                })
                && if n == 1 {
                    k.at.line < w.marker as u64
                } else {
                    k.at.line > w.marker as u64
                }
        });
        if k.is_none() {
            missing.push(n);
        }
        timely &= k.is_some_and(|k| k.at.when <= 79);
        targets.push(
            json!({"node":n,"life":life,"retained":n==1 && k.is_some(),"chosen":chosen,"commit":k}),
        );
    }
    let observed = if w.boundary(79).is_none() {
        "incomplete"
    } else if timely {
        "met"
    } else {
        "missed"
    };
    let status = if !w.complete || client.is_none() || f.fault.is_some() {
        "not_established"
    } else if !missing.is_empty() {
        "pending"
    } else {
        "none"
    };
    (
        json!({"observation":observed,"by":79,"deadline_boundary":w.boundary(79),"targets":targets}),
        json!({"status":status,"client":client,"missing":missing}),
    )
}

// The prefixes are not interchangeable. For the release we owe
// continuation, not new authority or new client knowledge. For the
// absent learner we owe both a fresh epoch and a particular delivery.
pub(super) fn assess(w: Window<'_>, c: &Cell, mut r: Value) -> Result<Value> {
    let cfg = c.config();
    let premises = host::measure_with_tail(&w, &cfg.acceptors)?;
    let before = account::read(&w.rows[..w.marker], &cfg);
    let f = account::read(w.outcome(), &cfg);
    let through_tail = account::read(w.rows, &cfg);
    let mut setup = controls(&w, c);
    let mut acquisition;
    let (mut knowledge, open);
    let story;
    let transfer;
    if c.delayed() {
        story = "delayed_replies";
        setup["release"] = release::inspect(&w, &before)?;
        acquisition = release::service(&w, c, &f);
        knowledge = json!({"observation":"not_requested","commits":f.knowledge});
        open = release::work(&w, &f);
        transfer = adopted(&f, OLD, OTHER)
            && adopted(&f, OTHER, NEW)
            && learned(&f, OTHER)
            && broadcast(&f, OTHER)
            && open["excluded"] == true
            && open["reissued"] == json!([])
            && open["fresh_certificate"] == true
            && broadcast(&f, NEW)
            && f.proposals.len() == 4
            && f.clients.len() == 2;
    } else {
        story = "missed_chosen";
        setup["absence"] = absent(&w, c, &before);
        let (a, winner) = authority(&w, c, &f);
        acquisition = a;
        if setup["absence"]["checked"] == true && before.fault.is_none() {
            (knowledge, open) = catch_up(&w, &f);
        } else {
            // Early off-script learning is a failed absence test, not
            // evidence that the subsequent catch-up deadline was missed.
            knowledge =
                json!({"observation":"not_established","by":79,"deadline_boundary":w.boundary(79)});
            open = json!({"status":"not_established"});
        }
        transfer = winner.is_some_and(|e| e.ballot == OTHER)
            && adopted(&f, OLD, OTHER)
            && learned(&f, OTHER)
            && broadcast(&f, OTHER)
            && f.proposals.len() == 2
            && f.clients.len() == 1;
    }
    let opening = if c.delayed() {
        &setup["release"]
    } else {
        &setup["absence"]
    };
    let script = setup["matched"] == true;
    let established = script && opening["checked"] == true && before.fault.is_none();
    let status = if established {
        "established"
    } else {
        "setup_not_reached"
    };
    setup["status"] = json!(status);
    let stop = w
        .rows
        .iter()
        .find(|r| r.what == "result" && r.fields["outcome"] == "refused");
    for part in [&mut acquisition, &mut knowledge] {
        part["conclusion"] = json!(conclusion(
            premises["status"].as_str().unwrap(),
            status,
            part["observation"].as_str().unwrap(),
            stop.is_some(),
            false
        ));
    }
    let expected = if c.delayed() {
        &[OLD, OTHER, NEW][..]
    } else {
        &[OLD, OTHER][..]
    };
    let launches = through_tail
        .reservations
        .iter()
        .map(|(b, _)| b)
        .eq(expected);
    let batch_error = batch_error(w.rows, &f);
    let met = transfer
        && launches
        && batch_error.is_none()
        && learned(&f, OLD)
        && broadcast(&f, OLD)
        && through_tail.retries.is_empty()
        && through_tail.fault.is_none()
        && through_tail.proposals.len() == f.proposals.len();
    // An account fault ends certification, not observation. Keep the
    // actual Chosen inputs and Commits even after the first bad answer.
    let observed: Vec<_> = w
        .rows
        .iter()
        .filter(|r| {
            fulfilled(r, "commit")
                || (fulfilled(r, "send") && r.fields["message"]["type"] == "chosen")
        })
        .map(|r| json!({"line":line(r),"result":r}))
        .collect();
    let mut trace = json!({"status":if !w.complete {"incomplete"} else if met {"met"} else {"missed"},
        "fault":through_tail.fault,"stop":stop.map(line),"reservations":through_tail.reservations,
        "preemptions":f.preemptions,"retries":through_tail.retries,"transfer":transfer,
        "attempts":f.proposals,"commits":f.knowledge,"observed":observed});
    if through_tail.fault.is_none()
        && let Some(error) = batch_error
    {
        trace["batch_error"] = error;
    }
    let verified = w.complete
        && established
        && stop.is_none()
        && premises["status"] == "established"
        && obligations_met(&acquisition, &knowledge, &open, &trace);
    r["verdict"] = json!(if stop.is_some() {
        "stopped_by_inhabitant"
    } else if premises["status"] == "failed" {
        "no_conclusion"
    } else if !w.complete {
        "not_established"
    } else if verified {
        "supplement_verified"
    } else if !script {
        "setup_not_reached"
    } else {
        "supplement_miss"
    });
    r["supplement"] = json!({"story":story,"through":c.horizon,"verified":verified});
    r["premises"] = premises;
    r["setup"] = setup;
    r["acquisition"] = acquisition;
    r["knowledge"] = knowledge;
    r["open_work"] = open;
    r["trace"] = trace;
    Ok(r)
}
