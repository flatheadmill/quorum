//! A returning proposer can find service already in progress. Prove the
//! old owner's launch from the prefix. Neither its heartbeat alone nor the
//! absence of a new reservation identifies a continuing authority.
use super::*;
use crate::paxos_time::wire::{Message, Record};

fn incumbent<'a>(w: &Window, f: &'a Facts) -> Option<&'a Epoch> {
    let mut earlier = f.epochs.iter().filter(|e| e.ready.line < w.marker as u64);
    let e = earlier.next()?;
    (earlier.next().is_none()
        && live(w, e.ready)
        && live(w, e.reservation)
        && e.ready.when < w.case.s
        && churn::fresh_quorum(w, f, e)
        && e.preemption.is_none_or(|s| s.line > w.marker as u64)
        && e.death.is_none_or(|l| l > w.marker as u64)
        && e.blocking
            .as_ref()
            .is_none_or(|v| v.iter().any(|s| s.line > w.marker as u64)))
    .then_some(e)
}

pub(super) fn opening(
    w: &Window,
    c: &Cell,
    f: &Facts,
    report: &mut Value,
    faults: &mut Vec<Value>,
) {
    let zero = NodeId(0);
    let marker = w.marker as u64;
    let rounds = if c.high_return() { 2 } else { 1 };
    let expected: Vec<_> = (1..=rounds)
        .map(|r| {
            json!(Record::CampaignReserved {
                ballot: Ballot(r, zero)
            })
        })
        .collect();
    let saves: Vec<_> = f
        .reservations
        .iter()
        .filter(|(_, s)| s.node == zero && s.line < marker)
        .collect();
    let disk = w.opening.persistent.get(&zero);
    let start = f.publications.iter().find(|p| {
        p["cause"] == "start"
            && p["dispatch"]["node"] == 0
            && p["dispatch"]["when"] == c.s
            && p["dispatch"]["line"].as_u64().is_some_and(|l| l < marker)
    });
    let cuts = &report["cuts"];
    let reserved = disk == Some(&expected)
        && saves.len() == expected.len()
        && saves.iter().enumerate().all(|(i, (b, s))| {
            let round = i as u64 + 1;
            *b == Ballot(round, zero)
                && s.when == 9 * round
                && cuts[i]["results"] == json!([s.line])
        })
        && !f
            .packets
            .values()
            .any(|p| p.send.node == zero && p.send.line < marker)
        && start.is_some_and(|p| p["watermark"] == json!(Ballot(rounds, zero)));
    if !reserved {
        faults.push(json!({"kind":"return_reservation","line":marker}));
    }
    report["returning"] = json!({"records":disk,"start":start,"checked":reserved});

    let e = incumbent(w, f);
    let (covered, peers) = e.map(|e| coverage(e, c, c.s)).unwrap_or_default();
    let established = covered
        && e.is_some_and(|e| e.ballot == Ballot(1, NodeId(1)) && e.reservation.when == 20)
        && f.reservations
            .iter()
            .filter(|(_, s)| s.line < marker)
            .count()
            == expected.len() + 1;
    if !established {
        faults.push(json!({"kind":"incumbent_service","line":marker}));
    }
    // Keep the opening certificate independent of anything the return
    // might do to this epoch later.
    report["incumbent"] = json!({"checked":established,"through":c.s,
        "ballot":e.map(|e|e.ballot),"reservation":e.map(|e|e.reservation),
        "quorum":e.map(|e|&e.quorum),"ready":e.map(|e|e.ready),"service":peers});
}

// A Send before the marker may be received by the new life. Check the
// actual dispatch. Its effect on patience depends on the saved floor.
fn contact(w: &Window, f: &Facts, e: &Epoch) -> Option<(Site, Value)> {
    let zero = NodeId(0);
    let (id, p, d) = f
        .packets
        .iter()
        .filter_map(|(id, p)| {
            let d = p.delivered?;
            (d.line > w.marker as u64
                && d.node == zero
                && live(w, d)
                && p.to == zero
                && p.message == Message::Heartbeat { ballot: e.ballot }
                && p.backing == Some(e.reservation)
                && p.send.node == e.ready.node
                && p.send.life == e.ready.life
                && e.beats.contains(&(zero, p.send)))
            .then_some((id, p, d))
        })
        .min_by_key(|(_, _, d)| d.line)?;
    let dispatch = w.outcome().get(d.line as usize - 1)?;
    let arm = churn::schedule(w.outcome(), dispatch);
    (dispatch.what == "dispatch"
        && dispatch.why == "message"
        && dispatch.when == d.when
        && dispatch.fields["message_id"] == json!(id)
        && dispatch.fields["input_id"] == json!(d.input)
        && dispatch.fields["message"] == json!(p.message))
    .then(|| {
        (
            d,
            json!({"message_id":id,"send":p.send,"dispatch":d,
            "registration":arm.map(line),"deadline":arm.map(|r| &r.fields["deadline"])}),
        )
    })
}

pub(super) fn continuity(w: &Window, c: &Cell, f: &Facts) -> Value {
    if c.high_return() {
        return json!({"observation":"not_requested"});
    }
    let e = incumbent(w, f);
    let (covered, peers) = e.map(|e| coverage(e, c, c.horizon)).unwrap_or_default();
    let sealed = w.boundary(c.horizon);
    let sustained = sealed.is_some()
        && f.fault.is_none()
        && covered
        && e.is_some_and(|e| e.death.is_none() && e.blocking.is_none() && e.preemption.is_none())
        && f.epochs.len() == 1;
    let by = c.s + 4 + 1 + 3 - 1;
    let beat = e
        .and_then(|e| contact(w, f, e))
        .filter(|(d, proof)| proof["deadline"] == d.when + 9);
    let timely = beat.as_ref().is_some_and(|(d, _)| d.when <= by);
    let observation = if sealed.is_none() || f.fault.is_some() {
        "incomplete"
    } else if sustained && timely {
        "met"
    } else {
        "missed"
    };
    json!({"observation":observation,"epoch":e,"service":peers,"sustained":sustained,
        "contact":beat.map(|(_,proof)|proof),"contact_by":by,"timely":timely,"deadline_boundary":w.boundary(by),
        "horizon_boundary":sealed})
}

// A launch after silence can meet the same deadline. It does not show
// that the recovered floor let 0 campaign despite hearing a serving peer.
fn displacement(
    w: &Window,
    c: &Cell,
    f: &Facts,
    old: Option<&Epoch>,
    launch: Option<Site>,
) -> Value {
    let loss = old.and_then(|e| e.preemption);
    let (served, peers) = old
        .zip(loss)
        .map(|(e, at)| coverage(e, c, at.when))
        .unwrap_or_default();
    let beat = old.and_then(|e| contact(w, f, e));
    let refused = beat.as_ref().zip(launch).is_some_and(|((d, proof), s)| {
        d.line < s.line
            && proof["registration"].is_null()
            && !w.outcome()[w.marker..]
                .iter()
                .take_while(|r| line(r) < s.line)
                .any(|r| crate::progress::fulfilled(r, "schedule") && r.fields["node"] == 0)
    });
    json!({"through":loss,"service":peers,"served":served,
        "lower_heartbeat":beat.map(|(_,proof)|proof),"refused":refused})
}

pub(super) fn trace(w: &Window, c: &Cell, f: &Facts, winner: Option<&Epoch>) -> Value {
    let launches: Vec<_> = f
        .reservations
        .iter()
        .copied()
        .filter(|(_, s)| s.line > w.marker as u64)
        .collect();
    let old = incumbent(w, f);
    let high = c.high_return();
    let by = c.s + 9 + 1 + 2 * 3;
    let arithmetic = c.s == 40
        && c.drain == 3
        && c.t0 == 43
        && c.horizon == 168
        && c.tail == 3
        && if high {
            c.expect["acquisition"] == by && c.expect["contact"].is_null()
        } else {
            c.script["cuts"] == json!([9])
                && c.expect["acquisition"].is_null()
                && c.expect["contact"] == c.s + 4 + 1 + 3 - 1
        };
    let retired = old.is_some_and(|e| {
        churn::retired(e)
            && e.death.is_none()
            && e.preemption
                .is_some_and(|s| f.preemptions == [s] && s.line > w.marker as u64)
    });
    let budget = if high {
        matches!(launches.as_slice(),[(Ballot(3,NodeId(0)),s)] if live(w,*s))
    } else {
        launches.is_empty()
    };
    // The outcome budgets alone do not distinguish a shortened Start
    // interval. Check the actual registration, not the account's forecast.
    let arm = w
        .opening
        .clocks
        .get(&NodeId(0))
        .and_then(|l| l.registration);
    let takeover = high.then(|| displacement(w, c, f, old, launches.first().map(|(_, s)| *s)));
    let handoff = if let Some(proof) = &takeover {
        proof["served"] == true
            && proof["refused"] == true
            && retired
            && f.epochs.len() == 2
            && winner.is_some_and(|e| launches == [(e.ballot, e.reservation)])
    } else {
        !retired && f.preemptions.is_empty() && f.epochs.len() == 1
    };
    let ok = arithmetic
        && arm.is_some_and(|t| t.0 == c.s + 9)
        && budget
        && handoff
        && f.retries.is_empty()
        && f.fault.is_none()
        && f.clients.is_empty()
        && f.knowledge.is_empty()
        && f.proposals.is_empty();
    json!({"status":if ok {"met"}else{"missed"},"fault":f.fault,"arithmetic":arithmetic,
        "return_arm":arm,"displacement":takeover,"launch_budget":budget,"reservations":launches,"incumbent_retired":retired,
        "local_preemptions":f.preemptions,"handoff_checked":handoff,"retries":f.retries})
}

pub(super) fn check(w: &Window, c: &Cell, f: &Facts, r: &mut Value) {
    let mut ongoing = continuity(w, c, f);
    let premise = r["premises"]["status"].as_str().unwrap();
    let setup = r["setup"]["status"].as_str().unwrap();
    let stopped = r.get("stop").is_some();
    ongoing["conclusion"] = json!(conclusion(
        premise,
        setup,
        ongoing["observation"].as_str().unwrap(),
        stopped,
        false
    ));
    let established = w.complete
        && !stopped
        && premise == "established"
        && setup == "established"
        && f.fault.is_none();
    let required = if c.high_return() {
        &r["acquisition"]
    } else {
        &ongoing
    };
    let verified =
        established && obligations_met(required, &r["knowledge"], &r["open_work"], &r["trace"]);
    if established {
        r["verdict"] = json!(if verified {
            "supplement_verified"
        } else {
            "supplement_miss"
        });
    }
    r["continuity"] = ongoing;
    r["supplement"] = json!({"verified":verified,"through":c.horizon,
        "requires":if c.high_return(){"acquisition"}else{"continuity"}});
}
