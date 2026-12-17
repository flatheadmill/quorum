//! At the last round, a smaller proposer can have no successor.
//! Judge the serviced opportunity, not elapsed silence or a time bound.
use super::*;
use crate::paxos_time::wire::{Message, Record};
use crate::progress::fulfilled;
use crate::tape::{self, Event};
use crate::timed_paxos_account::Packet;
use crate::{Incarnation, MessageId};

const TOP: Ballot = Ballot(u64::MAX, NodeId(2));
const ZERO: NodeId = NodeId(0);

fn promised() -> Value {
    json!(Record::Promised {
        ballot: TOP,
        from_slot: Slot(0)
    })
}

fn controls(w: &Window) -> Value {
    let expected = json!([
        [0, "spawn", 0],
        [0, "spawn", 1],
        [0, "spawn", 2],
        [0, "crash", 0, null],
        [0, "partition", 2, 0, 25],
        [24, "crash", 2, null],
        [24, "recover", 0],
        [25, "interval"],
        [60, "recover", 2]
    ]);
    let mut actions = vec![];
    let mut lines = vec![];
    for r in w.rows {
        let action = match r.what.as_str() {
            "partition" => json!([
                r.when,
                "partition",
                r.fields["from"],
                r.fields["to"],
                r.fields["until"]
            ]),
            // The attempt is scripted. Its outcome is an obligation.
            "recover" if r.fields["node"] == 2 => json!([r.when, "recover", 2]),
            _ => {
                let Some(x) = setup::control(r) else { continue };
                x
            }
        };
        actions.push(action);
        lines.push(line(r));
    }
    let matched = expected.as_array() == Some(&actions)
        && w.rows
            .iter()
            .all(|r| !fulfilled(r, "send") || r.fields["delay"] == 1);
    let empty = w.opening.effective_partitions().is_empty()
        && w.opening.arrived.is_empty()
        && w.opening.pending.iter().all(|p| p.to == NodeId(2));
    json!({"status":if matched && empty {"established"} else {"setup_not_reached"},
        "controls":actions,"lines":lines,"matched":matched,"clear_to_live":empty,"marker":w.marker})
}

fn same_turn(a: Site, b: Site) -> bool {
    (a.node, a.life, a.input) == (b.node, b.life, b.input) && a.line < b.line
}

// Includes the owner's own Prepare. The two timely voters belong to
// the earlier live set, not the one at the interval marker.
fn promise(f: &Facts, request: (MessageId, &Packet), reply: &Packet) -> bool {
    let (id, p) = request;
    let (Some(input), Some(save)) = (p.delivered, reply.backing) else {
        return false;
    };
    p.message
        == Message::Prepare {
            ballot: TOP,
            from_slot: Slot(0),
        }
        && input.node == p.to
        && f.promises.contains(&(TOP, save))
        && same_turn(input, save)
        && same_turn(save, reply.send)
        && reply.to == NodeId(2)
        && reply.responding_to == Some(id)
        && reply.message
            == Message::Promise {
                ballot: TOP,
                from_slot: Slot(0),
                accepted: vec![],
            }
}

fn campaign(w: &Window, f: &Facts) -> Option<Value> {
    let [e] = f.epochs.as_slice() else {
        return None;
    };
    let mut wire = vec![];
    for r in w.rows.iter().filter(|r| fulfilled(r, "send")) {
        let id = r.get("message_id").ok()?;
        let p = f.packets.get(&id)?;
        if p.send.line != line(r) {
            return None;
        }
        wire.push((id, p));
    }
    let &[(_, a), p0, p1, p2, (_, v1), (_, v2), (_, hb), (_, late)] = wire.as_slice() else {
        return None;
    };
    let owner = e.reservation;
    let launch = w.rows.iter().find(|r| {
        r.what == "dispatch" && r.why == "wake" && r.fields["input_id"] == owner.input.0
    })?;
    let issued = e.ballot == TOP
        && w.rows
            .iter()
            .filter(|r| {
                r.what == "desire"
                    && r.why == "save"
                    && r.fields["record"]["record"] == "campaign_reserved"
            })
            .map(|r| json!([r.fields["node"], r.fields["record"]]))
            .eq([json!([2, Record::CampaignReserved { ballot: TOP }])])
        && owner.node == NodeId(2)
        && owner.when == 20
        && f.reservations == [(TOP, owner)]
        && a.message == Message::Announce { ballot: TOP }
        && a.to == ZERO
        && [a, p0.1, p1.1, p2.1]
            .iter()
            .all(|p| p.backing == Some(owner) && same_turn(owner, p.send))
        && [p0.1.to, p1.1.to, p2.1.to] == [ZERO, NodeId(1), NodeId(2)];
    let votes = e.quorum.len() == 2
        && [(p1, v1), (p2, v2)]
            .iter()
            .zip(&e.quorum)
            .all(|(&(q, v), vote)| {
                promise(f, q, v)
                    && q.1.delivered.is_some_and(|d| d.when == 21)
                    && vote.request_send == q.1.send
                    && v.backing == Some(vote.backing)
                    && v.send == vote.reply_send
                    && v.delivered == Some(vote.dispatch)
                    && vote.dispatch.when == 22
                    && vote.dispatch.node == NodeId(2)
            });
    // Membership of a Save in the certificate does not exclude a
    // second Save after replying. Voter 1 owes exactly this one record.
    let saves: Vec<_> = w
        .rows
        .iter()
        .filter(|r| fulfilled(r, "save") && r.fields["node"] == 1)
        .collect();
    let once = matches!(saves.as_slice(), [r] if r.fields["record"] == promised()
        && v1.backing.is_some_and(|s| s.line == line(r)));
    let ready = e.ready.when == 22
        && v2.delivered == Some(e.ready)
        && e.beats == [(ZERO, hb.send)]
        && same_turn(e.ready, hb.send)
        && hb.message == Message::Heartbeat { ballot: TOP }
        && hb.backing == Some(owner)
        && hb.to == ZERO
        && e.preemption.is_none()
        && e.blocking.is_none()
        && e.death.is_some_and(|n| {
            let r = &w.rows[n as usize - 1];
            r.what == "crash" && r.when == 24 && r.fields["node"] == 2
        });
    let delayed = [a, p0.1, hb].map(|p| p.delivered);
    let [Some(announce), Some(prepare), Some(contact)] = delayed else {
        return None;
    };
    let ordered = announce.line < prepare.line
        && prepare.line < contact.line
        && contact.line < w.marker as u64
        && [announce, prepare, contact]
            .iter()
            .all(|d| d.node == ZERO && d.life == Incarnation(1) && d.when == 25);
    let dropped = late.dropped.and_then(|n| w.rows.get(n as usize - 1));
    let acceptor = promise(f, p0, late)
        && late.delivered.is_none()
        && dropped.is_some_and(|d| {
            d.what == "drop" && d.when == 26 && d.fields["reason"] == "crashed_recipient"
        });
    Some(
        json!({"checked":issued && votes && once && ready && ordered && acceptor,
        "voter_one_saves":saves.into_iter().map(line).collect::<Vec<_>>(),
        "launch":line(launch),"rank":1,"epoch":e,"issued":issued,"votes":votes,"ready":ready,
        "ordered":ordered,"delayed":[a,p0.1,hb],"acceptor_response":acceptor,"promise":late}),
    )
}

// Only testimony delivered to the new life before its opportunity
// counts. The dead leader's reservation alone says nothing about 0's W.
fn opportunity(w: &Window) -> Value {
    let life =
        |r: &&Event| r.what == "dispatch" && r.fields["to"] == 0 && r.fields["incarnation"] == 1;
    let mut inputs = w.rows[..w.marker].iter().filter(life);
    let start = inputs.next().filter(|r| r.why == "start" && r.when == 24);
    let contacts: Vec<_> = inputs.collect();
    let evidence = contacts.len() == 3
        && contacts
            .iter()
            .zip(["announce", "prepare", "heartbeat"])
            .all(|(r, kind)| {
                r.why == "message"
                    && r.when == 25
                    && r.fields["from"] == 2
                    && r.fields["message"]["type"] == kind
                    && r.fields["message"]["ballot"] == json!(TOP)
            });
    let records = w
        .opening
        .persistent
        .get(&ZERO)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let floor = evidence && records == [promised()];
    let initial = start.and_then(|s| churn::schedule(w.rows, s));
    let replacement = contacts.first().and_then(|r| churn::schedule(w.rows, r));
    let due = w
        .opening
        .clocks
        .get(&ZERO)
        .and_then(|l| l.registration.map(|t| t.0));
    let wakes: Vec<_> = w.rows[w.marker..]
        .iter()
        .filter(life)
        .filter(|r| r.why == "wake")
        .collect();
    let wake = wakes.first().copied();
    let close = wake
        .and_then(|r| w.rows.get(line(r) as usize))
        .filter(|r| r.what == "close" && r.fields["count"] == 0);
    // Include desires, even if refused or never drained. No traffic
    // reaches this life after the marker in the declared execution.
    let effects: Vec<_> = w.rows[w.marker..]
        .iter()
        .filter(|r| r.what == "desire" && r.fields["node"] == 0)
        .map(|r| json!({"line":line(r),"desire":r}))
        .collect();
    let serviced = wakes.len() == 1 && wake.is_some_and(|r| Some(r.when) == due);
    let timing = initial.is_some_and(|r| r.fields["deadline"] == 33)
        && replacement.is_some_and(|r| r.fields["deadline"] == 34)
        && due == Some(34)
        && wake.is_some_and(|r| r.when == 34);
    let observed = floor && serviced && close.is_some() && effects.is_empty();
    json!({"observation":if !w.complete {"incomplete"} else if observed {"met"} else {"missed"},
        "inferred_role":if w.complete && observed {"exhausted"}else{"not_established"},
        "node":0,"life":1,"start":start.map(line),"initial_arm":initial.map(line),
        "contacts":contacts.into_iter().map(line).collect::<Vec<_>>(),
        "watermark":evidence.then_some(TOP),"local_prefix":records,"floor_checked":floor,
        "replacement_arm":replacement.map(line),"due":due,"timing":timing,
        "wakes":wakes.into_iter().map(line).collect::<Vec<_>>(),"serviced":serviced,
        "empty_close":close.map(line),"effects":effects})
}

// Compare the account's duty at the consumed Wake with the wire
// evidence. No publication can stand in for a missing dispatch.
fn duties(w: &Window, f: &Facts, role: &Value) -> bool {
    let arms = w
        .rows
        .iter()
        .filter(|r| fulfilled(r, "schedule"))
        .map(|r| json!([r.when, r.fields["node"], r.fields["deadline"]]));
    let expected = [
        [0, 0, 9],
        [0, 2, 20],
        [20, 2, 28],
        [22, 2, 26],
        [24, 0, 33],
        [25, 0, 34],
    ];
    let Some(wake) = f
        .publications
        .iter()
        .find(|p| p["dispatch"]["line"] == role["wakes"][0])
    else {
        return false;
    };
    arms.eq(expected.map(|a| json!(a)))
        && wake["cause"] == "wake"
        && wake["watermark"] == json!(TOP)
        && wake["grace"] == json!(TOP)
        && ["acquire", "p1", "p2", "heartbeat", "surviving", "expected"]
            .iter()
            .all(|k| wake.get(k).is_some_and(Value::is_null))
}

// A remote maximum in a Promise is not an own maximum reservation.
// Check the precise prefix, not a generic construction error string.
fn reconstruction(rows: &[Event]) -> Value {
    let saves: Vec<_> = rows
        .iter()
        .filter(|r| fulfilled(r, "save") && r.fields["node"] == 2)
        .collect();
    let records: Vec<_> = saves.iter().map(|r| r.fields["record"].clone()).collect();
    let hash = tape::save_prefix_hash(&records);
    let own = records == [json!(Record::CampaignReserved { ballot: TOP }), promised()];
    let attempt = rows
        .iter()
        .find(|r| r.what == "recover" && r.fields["node"] == 2);
    let failed = attempt.is_some_and(|r| {
        r.when == 60
            && r.fields["outcome"] == "failed"
            && r.fields["previous_incarnation"] == 0
            && r.fields["incarnation"] == 0
            && r.fields["offset"].is_null()
            && r.fields["save_count"] == 2
            && r.fields["save_prefix_sha256"] == hash
    });
    let starts: Vec<_> = rows
        .iter()
        .filter(|r| r.what == "dispatch" && r.why == "start" && r.fields["to"] == 2)
        .map(line)
        .collect();
    json!({"checked":own && failed && starts.len()==1,"prefix":records,"saves":saves.into_iter().map(line).collect::<Vec<_>>(),
        "own_maximum":own,"attempt":attempt.map(line),"result":attempt,"failed":failed,"starts":starts})
}

pub(super) fn assess(w: Window<'_>, c: &Cell, mut r: Value) -> Result<Value> {
    let cfg = c.config();
    let premises = host::measure_with_tail(&w, &cfg.acceptors)?;
    let setup = controls(&w);
    let f = account::read(w.rows, &cfg);
    let campaign = campaign(&w, &f);
    let construction = reconstruction(w.rows);
    let mut role = opportunity(&w);
    let stop = w
        .rows
        .iter()
        .find(|r| r.what == "result" && r.fields["outcome"] == "refused");
    role["conclusion"] = json!(conclusion(
        premises["status"].as_str().unwrap(),
        setup["status"].as_str().unwrap(),
        role["observation"].as_str().unwrap(),
        stop.is_some(),
        false
    ));
    let duties = duties(&w, &f, &role);
    let trace = f.fault.is_none()
        && duties
        && f.retries.is_empty()
        && f.clients.is_empty()
        && f.proposals.is_empty()
        && f.knowledge.is_empty()
        && role["timing"] == true
        && campaign.as_ref().is_some_and(|p| p["checked"] == true)
        && construction["checked"] == true;
    let verified = w.complete && trace && role["conclusion"] == "satisfied";
    r["verdict"] = json!(if stop.is_some() {
        "stopped_by_inhabitant"
    } else if premises["status"] == "failed" {
        "no_conclusion"
    } else if !w.complete {
        "not_established"
    } else if verified {
        "supplement_verified"
    } else if setup["status"] != "established" {
        "setup_not_reached"
    } else {
        "supplement_miss"
    });
    r["setup"] = setup;
    r["premises"] = premises;
    r["acquisition"] = role;
    r["knowledge"] = json!({"observation":"not_requested","conclusion":"not_requested"});
    r["open_work"] = if !w.complete || f.fault.is_some() {
        json!({"status":"not_established"})
    } else if f.clients.is_empty() {
        json!({"status":"none"})
    } else if f.exhausted_queues.len() == f.clients.len() {
        json!({"status":"pending","pending":f.exhausted_queues})
    } else {
        // A replacement can queue the same value without inheriting
        // the old occurrence. Absence from a live FIFO alone proves
        // neither loss nor completion: allocation also removes it.
        let queued: BTreeSet<_> = f.exhausted_queues.iter().map(|o| o.client.line).collect();
        let other: Vec<_> = f
            .clients
            .iter()
            .filter(|o| !queued.contains(&o.client.line))
            .collect();
        json!({"status":"not_established","pending":f.exhausted_queues,
            "outside_exhausted_queues":other})
    };
    r["trace"] = json!({"status":if !w.complete {"incomplete"} else if trace {"met"} else {"missed"},
        "campaign":campaign,"reconstruction":construction,"publications":f.publications,"duties":duties,
        "reservations":f.reservations,"fault":f.fault,"stop":stop.map(line)});
    r["supplement"] =
        json!({"story":"proposer_exhaustion","through":c.horizon,"verified":verified});
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scenarios;
    use std::io;

    // Synthetic changes to one witness at a time, not other executions.
    fn fixture(test: impl FnOnce(Window<'_>, Facts)) {
        let c = cases::cell("P.exhaustion").unwrap();
        let sim = scenarios::capture(&c.id, Box::new(io::sink())).unwrap();
        let marker = sim.check_projection().unwrap().interval.unwrap();
        let rows = sim.rows();
        let case = contract(c);
        let w = Window {
            rows,
            marker,
            case: &case,
            opening: Projection::from_rows(&rows[..marker - 1]).unwrap(),
            complete: true,
            next_advance: None,
        };
        let f = account::read(rows, &c.config());
        assert!(f.fault.is_none());
        assert_eq!(campaign(&w, &f).unwrap()["checked"], true);
        assert_eq!(opportunity(&w)["inferred_role"], "exhausted");
        assert_eq!(reconstruction(w.rows)["checked"], true);
        assert!(duties(&w, &f, &opportunity(&w)));
        test(w, f);
    }

    #[test]
    fn absence_of_duties_alone_does_not_authorize_clients() {
        let c = cases::cell("P.exhaustion").unwrap().config();
        for n in [0, 1] {
            let mut rows = vec![];
            let mut dispatch = |why, t| {
                rows.push(Event::new(
                    t,
                    format!("node:{n}"),
                    "dispatch",
                    why,
                    json!({"to":n,"incarnation":0,"input_id":t,"observed_at":t,
                        "message":{"type":"propose","value":"v"}}),
                ));
            };
            if n == 1 {
                dispatch("start", 0); // Started, but not a proposer.
            }
            dispatch("client", 1);
            let f = account::read(&rows, &c);
            assert_eq!(f.fault.unwrap()["reason"], "unsupported client role");
            assert!(f.clients.is_empty());
        }
    }

    #[test]
    fn the_dead_owners_maximum_is_not_testimony_at_zero() {
        fixture(|w, _| {
            let mut rows = w.rows.to_vec();
            for r in &mut rows {
                if r.what == "dispatch" && r.why == "message" && r.fields["to"] == 0 {
                    r.fields["from"] = json!(1);
                }
            }
            let role = opportunity(&Window { rows: &rows, ..w });
            assert_eq!(role["serviced"], true);
            assert!(role["watermark"].is_null());
            assert_eq!(role["inferred_role"], "not_established");
        });
    }

    #[test]
    fn silence_without_an_acquisition_wake_is_not_exhaustion() {
        fixture(|w, _| {
            let mut rows = w.rows.to_vec();
            let i = opportunity(&w)["wakes"][0].as_u64().unwrap() as usize - 1;
            rows.drain(i..i + 2);
            let role = opportunity(&Window { rows: &rows, ..w });
            assert_eq!(role["floor_checked"], true);
            assert_eq!(role["serviced"], false);
            assert_eq!(role["inferred_role"], "not_established");
        });
    }

    #[test]
    fn the_publication_must_account_for_the_consumed_duty() {
        fixture(|w, mut f| {
            let role = opportunity(&w);
            for (key, wrong) in [
                ("grace", json!(null)),
                ("cause", json!("message")),
                ("p1", json!(42)),
                ("p2", json!(42)),
                ("heartbeat", json!(38)),
                ("watermark", json!(Ballot(u64::MAX - 1, NodeId(2)))),
                ("acquire", json!(43)),
                ("surviving", json!(34)),
                ("expected", json!({"deadline":43})),
            ] {
                let last = f.publications.last_mut().unwrap();
                let right = last[key].take();
                last[key] = wrong;
                assert!(!duties(&w, &f, &role));
                f.publications.last_mut().unwrap()[key] = right;
            }
            let last = f.publications.last_mut().unwrap();
            let site = last["dispatch"]["line"].as_u64().unwrap();
            last["dispatch"]["line"] = json!(site - 1);
            assert!(!duties(&w, &f, &role));
        });
    }

    #[test]
    fn the_owners_last_turn_ends_at_its_own_crash() {
        fixture(|w, mut f| {
            let e = &mut f.epochs[0];
            e.death = Some(e.death.unwrap() + 1); // recovery of 0, same tick
            assert_eq!(campaign(&w, &f).unwrap()["ready"], false);
        });
    }

    #[test]
    fn the_late_promise_needs_its_own_request_and_life() {
        fixture(|w, mut f| {
            let id = *f
                .packets
                .iter()
                .find(|(_, p)| p.send.node == ZERO)
                .unwrap()
                .0;
            let packet = f.packets.get_mut(&id).unwrap();
            let right = packet.responding_to.take();
            assert_eq!(campaign(&w, &f).unwrap()["acceptor_response"], false);
            let packet = f.packets.get_mut(&id).unwrap();
            packet.responding_to = right;
            packet.send.life = Incarnation(0);
            assert_eq!(campaign(&w, &f).unwrap()["acceptor_response"], false);
        });
    }

    #[test]
    fn a_failed_recovery_is_not_its_own_explanation() {
        fixture(|w, f| {
            // No such Save refusal can be issued by this bench. Even
            // in a reader-only edit, never charge an unfulfilled record.
            let mut rows = w.rows.to_vec();
            let i = f.reservations[0].1.line as usize - 1;
            rows[i].fields["outcome"] = json!("refused");
            let report = reconstruction(&rows);
            assert_eq!(report["result"]["outcome"], "failed");
            assert_eq!(report["own_maximum"], false);
            assert_eq!(report["checked"], false);
        });
    }

    // The first plain advance after a given line: a row that can be rewritten
    // without touching any turn.
    fn spare(rows: &[Event], after: u64) -> usize {
        rows.iter()
            .position(|r| line(r) > after && r.what == "advance")
            .unwrap()
    }
    fn rewrite(r: &mut Event, what: &str, why: &str, fields: Value) {
        r.what = what.into();
        r.why = why.into();
        for (k, v) in fields.as_object().unwrap() {
            r.fields.insert(k.clone(), v.clone());
        }
    }

    #[test]
    fn a_turn_that_did_not_close_empty_is_not_an_empty_answer() {
        fixture(|w, _| {
            let mut rows = w.rows.to_vec();
            let close = opportunity(&w)["empty_close"].as_u64().unwrap() as usize - 1;
            rows[close].fields["count"] = json!(1);
            let role = opportunity(&Window { rows: &rows, ..w });
            assert_eq!(role["serviced"], true);
            assert_eq!(role["inferred_role"], "not_established");
        });
    }

    #[test]
    fn a_desire_the_close_did_not_count_is_still_an_answer() {
        fixture(|w, _| {
            let mut rows = w.rows.to_vec();
            let wake = opportunity(&w)["wakes"][0].as_u64().unwrap();
            let i = spare(&rows, wake);
            // A desire of 0 after the marker, even without a result.
            rewrite(
                &mut rows[i],
                "desire",
                "schedule",
                json!({"node":0,"incarnation":1,"deadline":43}),
            );
            let role = opportunity(&Window { rows: &rows, ..w });
            assert!(role["empty_close"].is_u64());
            assert_eq!(role["effects"].as_array().unwrap().len(), 1);
            assert_eq!(role["inferred_role"], "not_established");
        });
    }

    #[test]
    fn a_second_wake_is_a_surviving_duty_even_with_an_empty_answer() {
        fixture(|w, _| {
            let mut rows = w.rows.to_vec();
            let wake = opportunity(&w)["wakes"][0].as_u64().unwrap();
            let i = spare(&rows, wake + 2);
            rewrite(
                &mut rows[i],
                "dispatch",
                "wake",
                json!({"to":0,"incarnation":1,"input_id":99}),
            );
            let role = opportunity(&Window { rows: &rows, ..w });
            assert_eq!(role["wakes"].as_array().unwrap().len(), 2);
            assert_eq!(role["serviced"], false);
            assert_eq!(role["inferred_role"], "not_established");
        });
    }

    #[test]
    fn a_wake_off_its_registration_is_not_the_acquisition_duty() {
        fixture(|w, _| {
            let mut rows = w.rows.to_vec();
            let wake = opportunity(&w)["wakes"][0].as_u64().unwrap() as usize - 1;
            rows[wake].when = 35;
            let role = opportunity(&Window { rows: &rows, ..w });
            assert_eq!(role["due"], 34);
            assert_eq!(role["serviced"], false);
            assert_eq!(role["inferred_role"], "not_established");
        });
    }

    #[test]
    fn the_floor_needs_the_fulfilled_promise_of_zero_not_only_what_it_heard() {
        fixture(|w, _| {
            let mut opening = w.opening.clone();
            opening.persistent.insert(ZERO, vec![]);
            let role = opportunity(&Window { opening, ..w });
            assert_eq!(role["watermark"], json!(TOP));
            assert_eq!(role["serviced"], true);
            assert_eq!(role["floor_checked"], false);
            assert_eq!(role["inferred_role"], "not_established");
        });
    }

    #[test]
    fn an_extra_reservation_desire_is_not_excused_by_the_absence_of_a_save() {
        fixture(|w, f| {
            let mut rows = w.rows.to_vec();
            // Before the marker, so the post-marker answer of 0 stays empty.
            let i = spare(&rows, 0);
            assert!(line(&rows[i]) < w.marker as u64);
            rewrite(
                &mut rows[i],
                "desire",
                "save",
                json!({"node":0,"record":Record::CampaignReserved { ballot: Ballot(u64::MAX, ZERO) }}),
            );
            let w = Window { rows: &rows, ..w };
            assert_eq!(opportunity(&w)["inferred_role"], "exhausted");
            assert_eq!(campaign(&w, &f).unwrap()["issued"], false);
        });
    }

    #[test]
    fn every_field_of_the_failed_construction_is_part_of_the_failure() {
        fixture(|w, _| {
            let at = reconstruction(w.rows)["attempt"].as_u64().unwrap() as usize - 1;
            for (field, wrong) in [
                ("outcome", json!("fulfilled")),
                ("incarnation", json!(1)),
                ("previous_incarnation", json!(1)),
                ("offset", json!(0)),
                ("save_count", json!(1)),
                ("save_prefix_sha256", json!("00")),
            ] {
                let mut rows = w.rows.to_vec();
                rows[at].fields[field] = wrong;
                let r = reconstruction(&rows);
                assert_eq!(r["own_maximum"], true);
                assert_eq!(r["checked"], false, "{field}");
            }
            let mut rows = w.rows.to_vec();
            rows[at].when = 59;
            assert_eq!(reconstruction(&rows)["checked"], false);
        });
    }

    #[test]
    fn a_start_after_the_failed_construction_is_a_new_life() {
        fixture(|w, _| {
            let mut rows = w.rows.to_vec();
            let at = reconstruction(w.rows)["attempt"].as_u64().unwrap();
            let i = spare(&rows, at);
            rewrite(
                &mut rows[i],
                "dispatch",
                "start",
                json!({"to":2,"incarnation":1}),
            );
            let r = reconstruction(&rows);
            assert_eq!(r["failed"], true);
            assert_eq!(r["checked"], false);
        });
    }

    #[test]
    fn the_announcement_not_the_prepare_replaces_the_start_arm() {
        fixture(|w, _| {
            let mut rows = w.rows.to_vec();
            let a = opportunity(&w);
            let arm = a["replacement_arm"].as_u64().unwrap() as usize - 1;
            let prepare = a["contacts"][1].as_u64().unwrap() as usize - 1;
            rows[arm].fields["parent_input_id"] = rows[prepare].fields["input_id"].clone();
            let role = opportunity(&Window { rows: &rows, ..w });
            assert_eq!(role["due"], 34);
            assert_eq!(role["serviced"], true);
            assert!(role["replacement_arm"].is_null());
            assert_eq!(role["timing"], false);
        });
    }

    #[test]
    fn the_voters_certificate_cannot_hide_a_second_save_after_its_reply() {
        fixture(|w, f| {
            let mut rows = w.rows.to_vec();
            let vote = &f.epochs[0].quorum[0];
            let i = spare(&rows, vote.reply_send.line);
            let mut duplicate = rows[vote.backing.line as usize - 1].clone();
            duplicate.seq = rows[i].seq;
            rows[i] = duplicate;
            let proof = campaign(&Window { rows: &rows, ..w }, &f).unwrap();
            assert_eq!(proof["votes"], true);
            assert_eq!(proof["voter_one_saves"].as_array().unwrap().len(), 2);
            assert_eq!(proof["checked"], false);
        });
    }
}
