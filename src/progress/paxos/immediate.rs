//! A control, not a second definition of authority. Separate a change in
//! the first answer, a missed trace budget, and loss of sustained service.
use super::*;
use crate::paxos_time::wire::Message;
use crate::progress::fulfilled;

// Until the first changed arm, the two staggered starts have the same
// inputs. Either a still-Idle peer hears the first campaign, or a live
// campaign is displaced. Later deliveries need not correspond at all.
fn difference(w: &Window, f: &Facts) -> Option<Value> {
    let idle = f
        .packets
        .values()
        .filter_map(|p| {
            if !matches!(
                p.message,
                Message::Announce { .. } | Message::Prepare { .. }
            ) || p.send.node == p.to
            {
                return None;
            }
            let d = p.delivered?;
            (!f.reservations
                .iter()
                .any(|(_, s)| s.node == p.to && s.line < d.line))
            .then_some(d)
        })
        .min_by_key(|s| s.line);
    let loss = f.preemptions.first().copied();
    let d = idle.into_iter().chain(loss).min_by_key(|s| s.line)?;
    let preempted = Some(d) == loss;
    let arm = w
        .outcome()
        .iter()
        .find(|r| fulfilled(r, "schedule") && r.fields["parent_input_id"] == json!(d.input));
    let expected = preempted.then_some(d.when + 1);
    let actual = arm.and_then(|r| r.fields["deadline"].as_u64());
    Some(
        json!({"dispatch":d,"kind":if preempted {"preempted"} else {"idle_campaign"},
        "healthy_deadline":d.when+9+11*d.node.0 as u64,
        "schedule":arm.map(line),"deadline":actual,
        "matched":expected==actual && preempted==arm.is_some()}),
    )
}

pub(super) fn trace(
    w: &Window,
    f: &Facts,
    contenders: [Value; 2],
    bound: u64,
    arithmetic: bool,
) -> Value {
    let diff = difference(w, f);
    let mut counts = [0; 2];
    let mut excess = None;
    for &(_, s) in &f.reservations {
        if let 1..=2 = s.node.0 {
            let n = &mut counts[s.node.0 as usize - 1];
            *n += 1;
            if *n == 2 && excess.is_none() {
                excess = Some(s);
            }
        }
    }
    let observed = arithmetic
        && f.fault.is_none()
        && contenders.iter().all(|c| c["matched"] == true)
        && f.reservations.iter().all(|(_, s)| live(w, *s))
        && diff.as_ref().is_some_and(|d| d["matched"] == true)
        && f.clients.is_empty()
        && f.proposals.is_empty()
        && f.knowledge.is_empty();
    let met = observed && excess.is_none() && f.retries.is_empty();
    json!({"status":if met {"met"} else {"missed"},"observed":observed,
        "fault":f.fault,"bound":bound,"arithmetic":arithmetic,"contenders":contenders,
        "first_timer_change":diff,"launches_by_rank_1_2":counts,"first_excess_launch":excess,
        "launch_budget":excess.is_none(),"reservations":f.reservations,
        "local_preemptions":f.preemptions,"retries":f.retries})
}

// A transient loss before the deadline does not itself prove a miss:
// another candidate can still earn authority. Wait for the deadline and
// the last disqualification of a timely candidate, whichever is later.
fn disproved(w: &Window, f: &Facts) -> Option<u64> {
    let mut at = w.boundary(w.case.acquire_by)?;
    for e in f
        .epochs
        .iter()
        .filter(|e| e.ready.when <= w.case.acquire_by)
    {
        let higher = f
            .reservations
            .iter()
            .find(|(b, _)| *b > e.ballot)
            .map(|(_, s)| s.line);
        let blocked = e
            .blocking
            .as_ref()
            .and_then(|sites| sites.iter().map(|s| s.line).max());
        let loss = [higher, blocked, e.death, e.preemption.map(|s| s.line)]
            .into_iter()
            .flatten()
            .min();
        // A service or uniqueness failure with no ballot/life loss
        // needs the completed observation, not an inferred last send.
        at = at.max(loss.unwrap_or(w.boundary(w.case.horizon)?));
    }
    Some(at)
}

pub(super) fn diagnose(w: &Window, f: &Facts, r: &mut Value) {
    if !w.complete
        || r.get("stop").is_some()
        || r["setup"]["status"] != "established"
        || r["premises"]["status"] != "established"
        || r["trace"]["observed"] != true
    {
        r["diagnostic"] = json!({"result":"not_established"});
        return;
    }
    let a = &r["acquisition"];
    let hit = a["conclusion"] == "satisfied";
    let missed = if hit { None } else { disproved(w, f) };
    let excess = r["trace"]["first_excess_launch"]["line"].as_u64();
    let retry = f.retries.first().map(|s| s.line);
    let first = [
        ("sustained_acquisition", missed),
        ("launch_budget", excess),
        ("retry", retry),
    ]
    .into_iter()
    .filter_map(|(kind, l)| l.map(|l| (kind, l)))
    .min_by_key(|(_, l)| *l)
    .map(|(kind, l)| json!({"kind":kind,"line":l,"when":w.rows[l as usize-1].when}));
    let transient: Vec<_> = f
        .epochs
        .iter()
        .filter(|e| a["sustained"] != json!(e.ready))
        .map(|e| e.ready)
        .collect();
    let late: Vec<_> = f
        .epochs
        .iter()
        .filter(|e| e.ready.when > w.case.acquire_by)
        .map(|e| e.ready)
        .collect();
    r["diagnostic"] = json!({"result":if hit {"hit"} else {"miss"},
        "first_failed_obligation":first,"acquisition_failure_line":missed,
        "transient_ready":transient,"late_ready":late});
    r["verdict"] = json!("diagnostic");
}
