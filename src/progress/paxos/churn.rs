//! A staggered Start promises an opportunity, not a campaign. Judge the
//! surviving registration after deliveries without consulting either node.
use super::*;
use crate::paxos_time::wire::Message;
use crate::progress::fulfilled;
use crate::tape::Event;

fn fires(c: &Cell) -> [u64; 2] {
    // Configured ranks (including dead 0), not ranks among survivors.
    [c.s + 9 + 11, 9 + 2 * 11]
}

pub(super) fn pause(c: &Cell) -> Option<(NodeId, u64, u64)> {
    let n = c.script["pause"].as_u64()?;
    let due = fires(c)[n as usize - 1];
    Some((NodeId(n as i32), due - 1, due))
}

// A higher reservation or loss of acceptor capacity can disqualify an
// epoch without stopping its owner's testimony. Only a local end counts.
// A heartbeat sent before that end may still arrive afterwards.
pub(super) fn retired(e: &Epoch) -> bool {
    let end = e
        .preemption
        .filter(|s| s.node == e.ready.node && s.life == e.ready.life)
        .map(|s| s.line)
        .or(e.death);
    end.is_some_and(|at| e.ready.line < at && e.beats.iter().all(|(_, send)| send.line < at))
}

// The account certifies request/reply identity, promised ballot and ordered
// answer. Here both voters must have built their durable support anew for
// this race, in response to this life's first Prepare batch.
pub(super) fn fresh_quorum(w: &Window, f: &Facts, e: &Epoch) -> bool {
    let r = e.reservation;
    let a = e.ready;
    let mut voters = BTreeSet::new();
    r.node == a.node
        && e.ballot.1 == r.node
        && f.reservations.contains(&(e.ballot, r))
        && e.quorum.len() == 2
        && e.quorum.iter().any(|v| v.dispatch == a)
        && e.quorum.iter().all(|v| {
            let q = v.request_send;
            let p = v.backing;
            let reply = v.reply_send;
            let d = v.dispatch;
            voters.insert(p.node)
                && live(w, p)
                && f.promises.contains(&(e.ballot, p))
                && (q.node, q.life, q.input) == (r.node, r.life, r.input)
                && (reply.node, reply.life, reply.input) == (p.node, p.life, p.input)
                && (d.node, d.life) == (a.node, a.life)
                && r.line < q.line
                && q.line < p.line
                && p.line < reply.line
                && reply.line < d.line
                && d.line <= a.line
        })
}

pub(super) fn schedule<'a>(rows: &'a [Event], input: &Event) -> Option<&'a Event> {
    rows.iter().find(|r| {
        fulfilled(r, "schedule")
            && r.fields["node"] == input.fields["to"]
            && r.fields["parent_input_id"] == input.fields["input_id"]
            && r.fields["incarnation"] == input.fields["incarnation"]
    })
}

fn opportunity(w: &Window, f: &Facts, node: NodeId, due: u64, immediate: bool) -> Value {
    let rows = w.outcome();
    let n = node.0;
    let start = rows[..w.marker - 1]
        .iter()
        .find(|r| r.what == "dispatch" && r.why == "start" && r.fields["to"] == n);
    let arm = start.and_then(|s| schedule(&rows[..w.marker - 1], s));
    let opening = w.opening.clocks.get(&node);
    let armed = arm.is_some_and(|r| r.fields["deadline"] == due)
        && opening.is_some_and(|l| {
            l.registration
                .is_some_and(|t| t.0.checked_sub(l.offset) == Some(due))
        });
    let paused = w.case.pause.is_some_and(|(target, _, _)| target == node);
    let selection = due + u64::from(paused);
    // Before its first campaign this contender can hear only the peer's
    // owner testimony. Without grace it can learn a higher floor and
    // still launch. A checked heartbeat can replace either kind of arm.
    let mut arrivals = vec![];
    let mut floor = None;
    let mut replacement = None;
    for d in rows
        .iter()
        .take_while(|r| r.when <= selection)
        .filter(|r| r.what == "dispatch" && r.why == "message" && r.fields["to"] == n)
    {
        let arm = schedule(rows, d);
        let packet = d.get("message_id").ok().and_then(|id| f.packets.get(&id));
        if let Some(p) = packet
            && let Message::Announce { ballot }
            | Message::Prepare { ballot, .. }
            | Message::Heartbeat { ballot } = p.message
        {
            floor = floor.max(Some(ballot));
            if replacement.is_none()
                && (!immediate || matches!(p.message, Message::Heartbeat { .. }))
            {
                replacement = Some(
                    floor == Some(ballot)
                        && p.send.node != node
                        && live(w, p.send)
                        && p.to == node
                        && p.delivered.is_some_and(|s| s.line == line(d) && live(w, s))
                        && p.backing
                            .is_some_and(|s| f.reservations.contains(&(ballot, s)))
                        && arm.is_some_and(|r| r.fields["deadline"] == d.when + 9 + 11 * n as u64),
                );
            }
        }
        arrivals.push(
            json!({"dispatch":line(d),"when":d.when,"message_id":d.fields["message_id"],
            "send":packet.map(|p|p.send),"backing":packet.and_then(|p|p.backing),
            "from":d.fields["from"],"message":d.fields["message"],
            "schedule":arm.map(line),"deadline":arm.map(|r|&r.fields["deadline"])}),
        );
    }
    let wake = rows
        .iter()
        .find(|r| r.what == "dispatch" && r.why == "wake" && r.fields["to"] == n);
    let launches: Vec<_> = f
        .reservations
        .iter()
        .filter(|(_, s)| s.node == node)
        .collect();
    let (action, matched) = if let Some(replaced) = replacement {
        (
            "superseded",
            replaced && wake.is_none() && launches.is_empty(),
        )
    } else {
        let first = Ballot(1, node);
        let expected = if floor >= Some(first) {
            Ballot(2, node)
        } else {
            first
        };
        let launched = (immediate || launches.len() == 1)
            && matches!((wake, launches.first()),(Some(d),Some((b,s)))
            if d.when == selection && d.fields["input_id"] == json!(s.input)
            && d.fields["incarnation"] == json!(s.life) && live(w,*s)
            && s.when == selection && s.line > line(d) && *b == expected);
        ("launched", launched)
    };
    json!({"node":node,"start":start.map(line),"registration":arm.map(line),"due":due,
        "armed":armed,"paused":paused,"selection":selection,"selection_boundary":w.boundary(selection),
        "deliveries":arrivals,"wake":wake.map(line),"wake_at":wake.map(|r|r.when),
        "reservations":launches,"action":if matched {action} else {"unwitnessed"},
        "matched":armed && matched && w.boundary(selection).is_some()})
}

pub(super) fn trace(w: &Window, c: &Cell, f: &Facts, winner: Option<&Epoch>) -> Value {
    let [a, b] = fires(c);
    let bound = a.max(b) + 1 + 2 * 3;
    let arithmetic = c.t0 == c.s
        && c.drain == 0
        && c.script["fires"] == json!([a, b])
        && w.case.acquire_by == bound;
    let contenders = [
        opportunity(w, f, NodeId(1), a, c.immediate()),
        opportunity(w, f, NodeId(2), b, c.immediate()),
    ];
    if c.immediate() {
        return super::immediate::trace(w, f, contenders, bound, arithmetic);
    }
    let budget = contenders.iter().all(|x| x["matched"] == true)
        && f.reservations.iter().all(|(_, s)| live(w, *s))
        && (1..=2).contains(&f.reservations.len());
    let ok = arithmetic
        && budget
        && winner.is_some()
        && f.fault.is_none()
        && f.retries.is_empty()
        && f.clients.is_empty()
        && f.proposals.is_empty()
        && f.knowledge.is_empty();
    json!({"status":if ok {"met"} else {"missed"},"fault":f.fault,"bound":bound,
        "arithmetic":arithmetic,"contenders":contenders,"launch_budget":budget,
        "reservations":f.reservations,"local_preemptions":f.preemptions,"retries":f.retries})
}
