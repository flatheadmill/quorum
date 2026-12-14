//! Split-role authority: relative time starts at the witnessed campaign
//! cut, not at a reservation, an inferred timer expiry or the next winner.
use super::*;
use crate::{
    paxos_time::wire::{Message, Record},
    progress::fulfilled,
    tape::Event,
};

pub(super) fn anchor(case: &mut Case, prefix: &[Event]) -> Result<Option<Value>> {
    let Some(cut) = prefix
        .iter()
        .find(|r| r.what == "crash" && r.fields["node"] == 1 && !r.fields["cut"].is_null())
    else {
        return Ok(None);
    };
    let origin = cut.when;
    let absolute = |t: u64| origin.checked_add(t).ok_or("campaign offset overflow");
    case.s = absolute(case.s)?;
    case.acquire_by = absolute(case.acquire_by)?;
    case.horizon = absolute(case.horizon)?;
    Ok(Some(
        json!({"line":line(cut),"when":origin,"input":cut.fields["cut"]["input_id"],
        "incarnation":cut.fields["incarnation"],"completed":cut.fields["cut"]["completed_results"]}),
    ))
}

pub(super) fn cut(
    c: &Cell,
    dispatch: Option<&Event>,
    results: &[&Event],
    abandoned: Option<usize>,
) -> bool {
    let ballot = Ballot(1, NodeId(1));
    let Some((first, sends)) = results.split_first() else {
        return false;
    };
    dispatch.is_some_and(|d| d.why == "wake" && d.fields["to"] == 1)
        && c.script["cut"] == results.len()
        && matches!(results.len(), 3 | 4 | 6)
        && abandoned == Some(7 - results.len())
        && first.why == "save"
        && first.fields["record"] == json!(Record::CampaignReserved { ballot })
        && sends.iter().enumerate().all(|(i, r)| {
            let m = if i < 2 {
                Message::Announce { ballot }
            } else {
                Message::Prepare {
                    ballot,
                    from_slot: Slot(0),
                }
            };
            r.why == "send"
                && r.fields["to"] == [0, 2, 3, 4, 5][i]
                && r.fields["message"] == json!(m)
        })
}

pub(super) fn visible(
    w: &Window,
    c: &Cell,
    f: &Facts,
    report: &mut Value,
    faults: &mut Vec<Value>,
) {
    let at = w.case.s;
    let marker = w.marker as u64;
    let prefix = &w.rows[..w.marker - 1];
    let reg = prefix
        .iter()
        .rev()
        .find(|r| r.when <= 43 && fulfilled(r, "schedule") && r.fields["node"] == 1);
    let wake = prefix
        .iter()
        .find(|r| r.what == "dispatch" && r.why == "wake" && r.fields["to"] == 1 && r.when > 40);
    let cut = prefix
        .iter()
        .find(|r| r.what == "crash" && r.fields["node"] == 1);
    let b = Ballot(1, NodeId(1));
    let reservation = f
        .reservations
        .iter()
        .find(|(ballot, s)| *ballot == b && s.line < marker)
        .map(|(_, s)| *s);
    let anchored = matches!((reg,wake,cut,reservation),(Some(arm),Some(d),Some(end),Some(s))
        if (53..=63).contains(&at) && arm.fields["deadline"]==at && d.when==at && end.when==at
        && end.fields["cut"]["input_id"]==d.fields["input_id"]
        && d.fields["input_id"]==json!(s.input) && d.fields["incarnation"]==json!(s.life)
        && line(d)<s.line && s.line<line(end));
    if !anchored {
        faults.push(json!({"kind":"campaign_origin","line":marker}));
    }

    let by = at + w.case.drain;
    let announcement = f.packets.values().find(|p| {
        p.to == NodeId(2)
            && p.message == Message::Announce { ballot: b }
            && p.send.line < marker
            && p.backing == reservation
    });
    let heard = announcement
        .and_then(|p| p.delivered)
        .filter(|s| s.line > marker && s.when <= by && live(w, *s));
    let saved: Vec<_> = f
        .promises
        .iter()
        .filter(|(ballot, s)| *ballot == b && s.when <= by)
        .map(|(_, s)| *s)
        .collect();
    let voters: BTreeSet<_> = saved.iter().map(|s| s.node).collect();
    let expected: BTreeSet<_> = match c.script["cut"].as_u64() {
        Some(3) => BTreeSet::new(),
        Some(4) => BTreeSet::from([NodeId(3)]),
        _ => BTreeSet::from([NodeId(3), NodeId(4), NodeId(5)]),
    };
    if heard.is_none()
        || voters != expected
        || saved.len() != expected.len()
        || !saved.iter().all(|s| s.line > marker && live(w, *s))
    {
        faults.push(json!({"kind":"campaign_visibility","boundary":w.boundary(by)}));
    }
    report["campaign"] = json!({"registration":reg.map(line),"first_wake":wake.map(line),"reservation":reservation,
        "announcement_send":announcement.map(|p|p.send),"receipt":heard,"promises_by_drain":saved,"by":by});
}

// Check the two hidden geometries independently of the script generator.
// The old reservations are not authority; the surviving promises are the debt.
fn debt(c: &Cell) -> Vec<(Ballot, NodeId, u64)> {
    if c.hidden_two() {
        vec![
            (Ballot(5, NodeId(2)), NodeId(4), 156),
            (Ballot(7, NodeId(2)), NodeId(5), 220),
        ]
    } else if c.hidden() {
        vec![(Ballot(5, NodeId(2)), NodeId(5), 156)]
    } else {
        vec![]
    }
}
pub(super) fn prefix(w: &Window, c: &Cell, f: &Facts, report: &mut Value, faults: &mut Vec<Value>) {
    let marker = w.marker as u64;
    let reserved: Vec<_> = f
        .reservations
        .iter()
        .filter(|(_, s)| s.line < marker)
        .map(|(b, s)| (*b, s.when))
        .collect();
    let promises: Vec<_> = f
        .promises
        .iter()
        .filter(|(_, s)| s.line < marker)
        .map(|(b, s)| (*b, s.node, s.when))
        .collect();
    let expected = if c.nack_first() {
        vec![(Ballot(1, NodeId(0)), 9)]
    } else {
        [31, 62, 93, 124, 155, 188, 219]
            .into_iter()
            .take(if c.hidden_two() { 7 } else { 5 })
            .enumerate()
            .map(|(i, t)| (Ballot(1 + i as u64, NodeId(2)), t))
            .collect()
    };
    if reserved != expected
        || promises != debt(c)
        || !w.opening.pending.is_empty()
        || !w.opening.arrived.is_empty()
        || f.epochs.iter().any(|e| e.ready.line < marker)
    {
        faults.push(
            json!({"kind":if c.nack_first(){"nack_opening"}else{"hidden_prefix"},"line":marker}),
        );
    }
    if c.hidden_two() {
        report["hidden_ballots"] = json!(promises);
    }
}

// A new campaign may spend a hidden refusal at most once. A later old
// reply can change the watermark without buying another launch.
pub(super) fn charged(w: &Window, c: &Cell, f: &Facts, losses: &[&Site]) -> bool {
    let hidden = debt(c);
    let mut spent = BTreeSet::new();
    losses.iter().all(|s| {
        f.packets.values().any(|p| {
            let Message::Nack {
                promised_ballot: b, ..
            } = p.message
            else {
                return false;
            };
            p.delivered.as_ref() == Some(*s)
                && p.backing.is_some_and(|save| {
                    save.line < w.marker as u64
                        && save.node == p.send.node
                        && f.promises.contains(&(b, save))
                        && hidden.contains(&(b, save.node, save.when))
                })
                && spent.insert(b)
        })
    })
}

pub(super) fn nack_order(w: &Window, f: &Facts) -> Value {
    let high = Ballot(2, NodeId(0));
    let low = Ballot(1, NodeId(1));
    let fire: Vec<_> = f
        .reservations
        .iter()
        .filter(|(_, s)| s.line > w.marker as u64)
        .map(|(b, s)| (*b, s.when))
        .collect();
    let launches = fire == [(high, 20), (low, 20)];
    let prepare = |b| {
        f.packets.iter().find(|(_, p)| {
            p.to == NodeId(3)
                && p.message
                    == Message::Prepare {
                        ballot: b,
                        from_slot: Slot(0),
                    }
        })
    };
    let higher = prepare(high).and_then(|(_, p)| p.delivered);
    let lower = prepare(low);
    let low_at = lower.and_then(|(_, p)| p.delivered);
    let simultaneous =
        matches!((higher,low_at),(Some(h),Some(l)) if h.when==21 && l.when==21 && h.line<l.line);
    let nack = f.packets.values().find(|p| {
        p.send.node == NodeId(3)
            && p.to == low.1
            && p.message
                == Message::Nack {
                    rejected_ballot: low,
                    promised_ballot: high,
                }
            && lower.is_some_and(|(id, _)| p.responding_to == Some(*id))
            && p.backing.is_some_and(|s| {
                higher.is_some_and(|d| s.input == d.input) && f.promises.contains(&(high, s))
            })
    });
    let refused = nack.and_then(|p| p.delivered);
    let announced = f
        .packets
        .values()
        .find(|p| {
            p.send.node == high.1
                && p.to == low.1
                && p.message == Message::Announce { ballot: high }
        })
        .and_then(|p| p.delivered);
    let preempt = matches!((refused,announced),(Some(n),Some(a)) if n.when==22 && a.when==23 &&
        n.line<a.line && f.preemptions==[n] && live(w,n) && live(w,a));

    // Demand the public replacement at the refusal, then no second
    // publication for the announcement. Later ready contact may renew.
    let arms: Vec<_> = w
        .outcome()
        .iter()
        .filter(|r| {
            fulfilled(r, "schedule") && r.fields["node"] == 1 && (22..=23).contains(&r.when)
        })
        .collect();
    let grace = matches!(arms.as_slice(),[r] if r.when==22 && r.fields["deadline"]==42 &&
        refused.is_some_and(|s|r.fields["parent_input_id"]==json!(s.input)));
    json!({"checked":launches && simultaneous && preempt && grace,"fires":fire,
        "high_prepare":higher,"low_prepare":low_at,"promised":nack.and_then(|p|p.backing),
        "nack":refused,"announcement":announced,
        "grace_results":arms.iter().map(|r|line(r)).collect::<Vec<_>>()})
}
