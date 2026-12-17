//! The bench releases a batch, not three adjacent messages. Account
//! packet keys are identities, not admission ranks.
use super::*;

fn quiet(rows: &[Event], d: &Event) -> bool {
    rows.get(line(d) as usize).is_some_and(|r| {
        d.what == "dispatch"
            && r.what == "close"
            && r.fields["input_id"] == d.fields["input_id"]
            && r.fields["count"] == 0
    })
}

// In particular the Nack has no slot on the wire. Recover it from
// the request that elicited this answer, not from a rejected ballot.
fn ancestry(f: &Facts, d: &Event) -> Option<Value> {
    let id = d.get::<MessageId>("message_id").ok()?;
    let p = f.packets.get(&id)?;
    let delivered = p.delivered?;
    let request = p.responding_to?;
    let q = f.packets.get(&request)?;
    let received = q.delivered?;
    let saved = p.backing?;
    let (ballot, when, recorded) = match (&q.message, &p.message) {
        (
            Message::Prepare {
                ballot,
                from_slot: Slot(0),
            },
            Message::Promise {
                ballot: b,
                accepted,
                ..
            },
        ) if *ballot == OLD && b == ballot && accepted.is_empty() => (
            OLD,
            9,
            f.promises.contains(&(OLD, saved)) && saved.input == received.input,
        ),
        (
            Message::Accept {
                ballot,
                slot: Slot(0),
                value,
            },
            Message::Accepted {
                ballot: b,
                slot: Slot(0),
                value: v,
            },
        ) if *ballot == OLD && b == ballot && value == "old" && v == value => (
            OLD,
            12,
            proposal(f, OLD)
                .is_some_and(|a| a.sends.contains(&q.send) && a.supports.contains(&saved))
                && saved.input == received.input,
        ),
        (
            Message::Accept {
                ballot,
                slot: Slot(1),
                value,
            },
            Message::Nack {
                rejected_ballot,
                promised_ballot,
            },
        ) if *ballot == OLD
            && rejected_ballot == ballot
            && *promised_ballot == OTHER
            && value == "interrupted" =>
        {
            (
                OLD,
                21,
                f.promises.contains(&(OTHER, saved))
                    && saved.when == 21
                    && f.proposals
                        .iter()
                        .any(|a| a.ballot == OLD && a.slot == Slot(1) && a.sends.contains(&q.send)),
            )
        }
        (
            Message::Prepare {
                ballot,
                from_slot: Slot(0),
            },
            Message::Promise {
                ballot: b,
                accepted,
                ..
            },
        ) if *ballot == NEW
            && b == ballot
            && matches!(accepted.as_slice(),[a] if a.slot==Slot(0) && a.ballot==OTHER && a.value=="old") =>
        {
            (
                NEW,
                32,
                f.promises.contains(&(NEW, saved)) && saved.input == received.input,
            )
        }
        _ => return None,
    };
    let epoch = epoch(f, ballot)?;
    let same = recorded
        && q.backing == Some(epoch.reservation)
        && q.send.when == when
        && q.to == NodeId(5)
        && q.send.node == NodeId(0)
        && q.send.line < received.line
        && received.when == when + 1
        && received.node == NodeId(5)
        && received.life == p.send.life
        && received.input == p.send.input
        && received.line < p.send.line
        && saved.node == p.send.node
        && saved.life == p.send.life
        && saved.line < p.send.line
        && p.send.node == NodeId(5)
        && p.to == NodeId(0)
        && p.send.when == when + 1
        && delivered.node == p.to
        && delivered.life == q.send.life
        && delivered.when == 35
        && delivered.line == line(d)
        && json!(delivered.input) == d.fields["input_id"]
        && json!(p.message) == d.fields["message"];
    same.then(|| json!({"ballot":ballot,"request_id":request,"request":q,"reply_id":id,"reply":p}))
}

fn undisturbed(f: &Facts, d: &Event) -> bool {
    // The answers can witness silence. The account independently
    // derives which registration and obligations should survive it.
    f.publications.iter().any(|p| {
        p["dispatch"]["line"] == line(d)
            && p["watermark"] == json!(NEW)
            && p["grace"] == json!(OTHER)
            && p["acquire"].is_null()
            && p["p1"].is_null()
            && p["p2"] == 42
            && p["heartbeat"] == 38
            && p["surviving"] == 38
            && p["expected"].is_null()
    })
}

fn ready(w: &Window, f: &Facts) -> bool {
    epoch(f, NEW).is_some_and(|e| {
        e.reservation.when == 32
            && e.ready.when == 34
            && churn::fresh_quorum(w, f, e)
            && e.quorum.iter().map(|v| v.backing.node.0).eq([3, 4])
            && e.quorum.last().is_some_and(|v| v.dispatch == e.ready)
            && e.preemption.is_none()
            && e.death.is_none()
            && e.blocking.is_none()
    })
}

// Only prefix evidence through the marker enters the release check.
pub(super) fn inspect(w: &Window, f: &Facts) -> Result<Value> {
    let rows = &w.rows[..w.marker];
    let start = rows.partition_point(|r| r.when < 35);
    let before = Projection::from_rows(&rows[..start])?;
    let batch: Vec<_> = rows[start..]
        .iter()
        .filter(|r| r.why == "message" && matches!(r.what.as_str(), "dispatch" | "drop"))
        .collect();
    let ordered = batch
        .iter()
        .map(|r| r.fields["message_id"].clone())
        .eq(before.pending.iter().map(|e| json!(e.message_id)));
    let mut replies = vec![];
    let mut turns = vec![];
    let mut effects_ok = true;
    let mut response_ticks = vec![];
    for d in &batch {
        let id = d.get::<MessageId>("message_id")?;
        let p = f.packets.get(&id);
        let from = d.get::<NodeId>("from")?;
        let to = d.get::<NodeId>("to")?;
        turns.push(json!({"id":id,"send":p.map(|p|p.send.line),"from":from,"to":to,
            "admitted":d.fields["send_tick"],"kind":d.fields["message"]["type"],"action":d.what,"line":line(d)}));
        if to.0 > 1 {
            continue;
        }
        if from == NodeId(5) && to == NodeId(0) {
            let proof = ancestry(f, d);
            let silent = quiet(rows, d);
            let retained = undisturbed(f, d);
            response_ticks.push(d.get::<u64>("send_tick")?);
            effects_ok &= proof.is_some() && silent && retained;
            replies.push(json!({"dispatch":line(d),"id":id,"proof":proof,"empty_answer":silent,
                "duties_unchanged":retained,"publication":f.publications.iter().find(|p|p["dispatch"]["line"]==line(d))}));
        } else if p.is_some_and(|p| p.message == Message::Announce { ballot: NEW }) {
            effects_ok &= epoch(f, OTHER)
                .is_some_and(|e| e.preemption.is_some_and(|s| s.line == line(d)))
                && churn::schedule(rows, d).is_some_and(|r| r.fields["deadline"] == 55);
        } else {
            effects_ok &= quiet(rows, d);
        }
    }
    let pending = &w.opening.pending;
    let drain = w.opening.arrived.is_empty()
        && pending.iter().map(|p| p.from.0).eq([3, 4, 5])
        && pending.iter().all(|p| {
            p.to == NodeId(0)
                && p.send_tick == 35
                && p.deliver_tick == 36
                && p.payload == json!({"type":"accepted","slot":0,"value":"old","ballot":NEW})
        });
    let incumbent = ready(w, f);
    let released =
        before.effective_partitions().len() == 3 && w.opening.effective_partitions().is_empty();
    let current = proposal(f, NEW);
    let unweighted = current.is_some_and(|p| p.learned.is_none() && p.votes.is_empty());
    let clean = effects_ok
        && response_ticks == [10, 13, 22, 33]
        && unweighted
        && epoch(f, OTHER).is_some_and(churn::retired)
        && adopted(f, OTHER, NEW);
    Ok(
        json!({"checked":incumbent && released && ordered && clean && drain,
        "ready":epoch(f,NEW),"ready_from_pair":incumbent,"released":released,"advance":start+1,
        "batch":turns,"in_admission_order":ordered,"voter_5":replies,"no_weight_at_open":unweighted,
        "unchanged":clean,"pending":pending,"drain_by":36,"backlog_checked":drain}),
    )
}

pub(super) fn service(w: &Window, c: &Cell, f: &Facts) -> Value {
    let current = epoch(f, NEW);
    let (covered, peers) = current
        .map(|e| coverage(e, c, c.horizon))
        .unwrap_or_default();
    let sustained = covered
        && ready(w, f)
        && f.fault.is_none()
        && f.reservations
            .iter()
            .all(|(b, s)| *b <= NEW && s.line < w.marker as u64)
        && f.epochs
            .iter()
            .all(|e| e.ballot == NEW || churn::retired(e));
    let observation = if w.boundary(c.horizon).is_none() {
        "incomplete"
    } else if sustained {
        "met"
    } else {
        "missed"
    };
    json!({"observation":observation,"kind":"continuing","from":35,"through":100,
        "horizon_boundary":w.boundary(100),"epoch":current,"service":peers})
}

pub(super) fn work(w: &Window, f: &Facts) -> Value {
    let history = f
        .proposals
        .iter()
        .find(|p| p.slot == Slot(1) && p.ballot == OLD);
    let displacement = epoch(f, OLD).and_then(|e| e.preemption);
    let historical = history.is_some_and(|p| {
        p.issued == p.origin.client
            && p.issued.when == 21
            && p.origin.value == "interrupted"
            && p.adopted_from.is_none()
            && p.supports.is_empty()
            && p.learned.is_none()
            && p.sends.len() == 3
            && displacement.is_some_and(|s| {
                s.when == 23
                    && f.packets.values().any(|q| {
                        q.delivered == Some(s)
                            && q.send.node == NodeId(3)
                            && q.message
                                == Message::Nack {
                                    rejected_ballot: OLD,
                                    promised_ballot: OTHER,
                                }
                            && q.responding_to
                                .and_then(|id| f.packets.get(&id))
                                .is_some_and(|r| p.sends.contains(&r.send))
                    })
            })
    });
    // Do not stop looking at the first account fault: even a later
    // fresh allocation at a different slot would be a forbidden requeue.
    let reissued: Vec<_> = w
        .rows
        .iter()
        .filter(|r| {
            fulfilled(r, "send")
                && r.when > 21
                && r.fields["message"]["type"] == "accept"
                && (r.fields["message"]["slot"] != 0 || r.fields["message"]["value"] != "old")
        })
        .map(line)
        .collect();
    let current = proposal(f, NEW);
    let completed =
        learned(f, NEW) && current.is_some_and(|p| p.learned.is_some_and(|s| s.when == 36));
    let status = if !w.complete || f.fault.is_some() || current.is_none() {
        "not_established"
    } else if !completed {
        "pending"
    } else {
        "none"
    };
    json!({"status":status,"historical":history,"preempted":displacement,"excluded":historical,
        "reissued":reissued,"current":current,"fresh_certificate":completed})
}
