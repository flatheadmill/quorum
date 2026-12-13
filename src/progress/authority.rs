//! Distinguish a quorum-completing input from a sustained authority.
use super::{Window, history::History};
use serde_json::{Value, json};

pub(super) fn judge(w: &Window, h: &History) -> Value {
    let c = w.case;
    let mut candidates = vec![];
    let mut met = false;
    let mut any_timely = false;
    for e in &h.elections {
        let Some(q) = &e.quorum else { continue };
        let eligible = w
            .opening
            .clocks
            .get(&e.owner)
            .is_some_and(|clock| clock.incarnation == e.life)
            && c.live.contains(&e.owner);
        let timely = eligible
            && q.at <= c.acquire_by
            && if c.maintain {
                q.line < w.marker as u64
            } else {
                q.line > w.marker as u64
            };
        any_timely |= timely;
        let mut service = vec![];
        let mut continuous = e.lost.is_none();
        for &peer in c.live.iter().filter(|&&n| n != e.owner) {
            let sends = h
                .sends
                .values()
                .filter(|s| {
                    s.from == e.owner
                        && s.life == e.life
                        && s.to == peer
                        && s.serving == Some(e.term)
                        && s.line > q.line
                        && e.lost.is_none_or(|end| s.line < end)
                })
                .collect::<Vec<_>>();
            let first = sends.first().is_some_and(|s| s.input == q.input);
            let mut misses = Vec::new();
            if !first && let Some(boundary) = w.boundary(q.at) {
                misses
                    .push(json!({"kind":"missing_first_send","input":q.line,"boundary":boundary}));
            }
            for pair in sends.windows(2) {
                if pair[1].at - pair[0].at > c.max_gap {
                    misses.push(json!({"kind":"gap","after":pair[0].line,"next":pair[1].line,"due":pair[0].at+c.max_gap}));
                }
            }
            if let Some(last) = sends.last() {
                let due = last.at + c.max_gap;
                if due <= c.horizon
                    && let Some(boundary) = w.boundary(due)
                {
                    misses.push(
                        json!({"kind":"end_gap","after":last.line,"due":due,"boundary":boundary}),
                    );
                }
            }
            continuous &= misses.is_empty();
            service.push(json!({"target":peer,"sends":sends.iter().map(|s|s.line).collect::<Vec<_>>(),"misses":misses}));
        }
        let sustained = continuous && w.boundary(c.horizon).is_some();
        met |= timely && sustained;
        candidates.push(json!({"epoch":e,"eligible":eligible,"by_deadline":timely,
            "service":service,"sustained":sustained}));
    }
    let observation = if met {
        "met"
    } else if w.boundary(c.horizon).is_some() || (!any_timely && w.boundary(c.acquire_by).is_some())
    {
        "missed"
    } else {
        "incomplete"
    };
    let reason = match observation {
        "missed" if !any_timely => Some("no_timely_quorum"),
        "missed" => Some("authority_not_sustained"),
        _ => None,
    };
    json!({"observation":observation,"reason":reason,"by":c.acquire_by,"deadline_line":w.boundary(c.acquire_by),
        "horizon_line":w.boundary(c.horizon),"timely_quorum":any_timely,"unbacked_grants":h.unbacked_grants,"candidates":candidates,
        "elections":h.elections.iter().filter(|e|e.quorum.is_none()).collect::<Vec<_>>()})
}
