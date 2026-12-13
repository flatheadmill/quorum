//! Knowledge travels with a client occurrence through its durable placement.
//! A historical send is not a current obligation merely because it has no reply.
use super::{Window, history::History, line};
use crate::{Result, tape::Event};
use serde_json::{Value, json};

pub(super) fn judge(w: &Window, h: &History, row: Option<&Event>) -> Result<(Value, Value)> {
    let c = w.case;
    let observed = w.boundary(c.horizon).is_some();
    let Some(work) = &c.work else {
        return Ok((
            json!({"observation":"not_requested","line":w.marker}),
            json!({"status":if observed{"none"}else{"not_established"},"line":w.boundary(c.horizon),"as_of":c.horizon,"unknown":[],"attempts":[]}),
        ));
    };
    let Some(row) = row else {
        return Ok((
            json!({"observation":"incomplete"}),
            json!({"status":"not_established"}),
        ));
    };
    let client = row.get("input_id")?;
    let placement = h.clients.get(&client);
    let mut known = Vec::new();
    let mut unknown = Vec::new();
    let mut unknown_at_open = Vec::new();
    let mut timely = true;
    for target in &c.live {
        let life = w.opening.incarnations.get(target);
        let learned = h
            .learned
            .iter()
            .find(|l| l.node == *target && Some(&l.life) == life && l.entry.client == client);
        let before_open = learned.is_some_and(|l| l.line < w.marker as u64);
        if !before_open {
            unknown_at_open.push(*target);
        }
        if let Some(l) = learned {
            known.push(json!({"node":target,"life":life,"line":l.line,"when":l.at,"before_open":before_open,"on_time":l.at<=work.by}));
        } else {
            unknown.push(*target);
        }
        timely &= learned.is_some_and(|l| l.at <= work.by);
    }
    let mut attempts = vec![];
    for send in h.sends.values() {
        if !unknown.contains(&send.to) || !send.placements.iter().any(|p| p.client == client) {
            continue;
        }
        if !h.elections.iter().any(|e| {
            e.owner == send.from
                && e.life == send.life
                && Some(e.term) == send.serving
                && e.quorum.as_ref().is_some_and(|q| q.line < send.line)
                && c.live.contains(&send.from)
                && w.opening.incarnations.get(&send.from) == Some(&send.life)
                && e.lost.is_none()
        }) {
            continue;
        }
        let reply = h.replies.get(&send.id);
        if reply.is_some_and(|id| h.dispatched.contains_key(id)) {
            continue;
        }
        attempts.push(json!({"to":send.to,"message_id":send.id,"send":send.line,
            "dispatch":h.dispatched.get(&send.id),"reply_id":reply}));
    }
    // An already drained case is a real observation but cannot witness
    // any progress in this interval. One remaining target suffices.
    let observation = if unknown_at_open.is_empty() {
        "already_known"
    } else if timely {
        "met"
    } else if w.boundary(work.by).is_some() {
        "missed"
    } else {
        "incomplete"
    };
    Ok((
        json!({"observation":observation,"client":client,"client_line":line(row),"placement":placement,
            "unknown_at_open":unknown_at_open,"targets":known,"by":work.by,"deadline_line":w.boundary(work.by)}),
        json!({"status":if !observed{"not_established"} else if unknown.is_empty(){"none"}else{"open"},
            "as_of":c.horizon,"line":w.boundary(c.horizon),"client":client,"unknown":unknown,"attempts":attempts}),
    ))
}
