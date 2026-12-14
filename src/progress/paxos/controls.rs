//! The two negative controls have opposite causes. Neither earns matrix
//! credit. Check their evidence independently of the scenario's name.
use super::*;
use crate::progress::fulfilled;

pub(super) fn cold_wake(w: &Window, trace: &mut Value) {
    let owner = NodeId(0);
    let clock = w.opening.clocks.get(&owner);
    let due = clock.and_then(|life| life.registration.and_then(|d| d.0.checked_sub(life.offset)));
    let wake = w
        .outcome()
        .iter()
        .find(|r| r.what == "dispatch" && r.why == "wake" && r.fields["to"] == 0);
    let published = w.rows[..w.marker - 1]
        .iter()
        .find(|r| fulfilled(r, "schedule") && r.fields["node"] == 0);
    let paused = w.case.pause.is_some();
    let ok = due == Some(9)
        && published.is_some()
        && wake.is_some_and(|r| {
            r.when == if paused { 10 } else { 9 }
                && clock.is_some_and(|l| r.fields["incarnation"] == json!(l.incarnation))
        });
    trace["first_wake"] = json!({"registration":published.map(line),"due":due,"pause":w.case.pause,
        "dispatch":wake.map(line),"when":wake.map(|r|r.when),"matched":ok});
    if !ok {
        trace["status"] = json!("missed");
    }
}

// Even after an omitted arm stops the protocol ledger, the raw,
// projection-checked history can establish that there were no clients,
// proposals or effects at all. Silence does not certify an acquisition.
pub(super) fn silent(w: &Window) -> bool {
    w.outcome().iter().all(|r| match r.what.as_str() {
        "dispatch" => r.why == "start",
        "close" => r.fields["count"] == 0,
        "external" | "desire" | "attempt" | "result" => false,
        _ => true,
    })
}

pub(super) fn trace(w: &Window, c: &Cell, f: &Facts) -> Value {
    let starts: Vec<_> = w
        .outcome()
        .iter()
        .filter(|r| r.what == "dispatch" && r.why == "start")
        .map(line)
        .collect();
    let closes: Vec<_> = w
        .outcome()
        .iter()
        .filter(|r| r.what == "close" && r.fields["count"] == 0)
        .map(line)
        .collect();
    let arms: Vec<_> = w
        .outcome()
        .iter()
        .filter(|r| fulfilled(r, "schedule"))
        .map(line)
        .collect();
    let control = if c.id == cases::AVAILABILITY {
        f.fault.is_none()
            && f.epochs.is_empty()
            && f.proposals.is_empty()
            && f.clients.is_empty()
            && f.knowledge.is_empty()
            && matches!(f.reservations.as_slice(),[(Ballot(1,NodeId(0)),s)] if s.when==9)
    } else {
        starts.len() == 3 && closes.len() == 3 && silent(w) && f.fault.is_some()
    };
    json!({"status":if control && f.fault.is_none(){"met"}else{"missed"},
        "fault":f.fault,"starts":starts,"empty_answers":closes,"publications":arms,
        "reservations":f.reservations,"retries":f.retries,"control_shape":control})
}

pub(super) fn check(w: &Window, c: &Cell, r: &mut Value) {
    let unavailable = c.id == cases::AVAILABILITY;
    if unavailable {
        // No acquisition deadline is owed under a missing majority.
        r["acquisition"]["by"] = Value::Null;
        r["acquisition"]["deadline_boundary"] = Value::Null;
    }
    let cause = if unavailable {
        r["premises"]["status"] == "failed"
            && r["premises"]["failures"]
                .as_array()
                .is_some_and(|fs| fs.len() == 1 && fs[0]["kind"] == "no_majority")
            && r["acquisition"]["conclusion"] == "no_conclusion"
    } else {
        r["premises"]["status"] == "established" && r["acquisition"]["conclusion"] == "violated"
    };
    let verified = w.complete
        && cause
        && r.get("stop").is_none()
        && r["setup"]["status"] == "established"
        && r["trace"]["control_shape"] == true
        && r["acquisition"]["candidates"] == json!([])
        && r["open_work"]["status"] == "none";
    r["supplement"] = json!({"verified":verified,"control":c.id,"through":c.horizon,
        "cause":if unavailable{"no_majority"}else{"missing_start_arms"}});
    if w.complete && r.get("stop").is_none() {
        r["verdict"] = json!(if !verified {
            "supplement_miss"
        } else if unavailable {
            "no_conclusion"
        } else {
            "acquisition_violated"
        });
    }
}
