//! Continue the opening without lending the new Zero any of its old mail.
use quorum::{
    NodeId, Result,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape, time,
};
use serde_json::{Value, json};
use std::io;

const ZERO: NodeId = NodeId(0);
const ADA: NodeId = NodeId(3);
const OFFICE: NodeId = NodeId(4);

fn film(name: &str) -> Result<Tape> {
    let s = scenarios::capture(name, Box::new(io::sink()))?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert!(t.projection.finalized);
    let report = replay::timed(&t, Mode::Strict, scenarios::timed_factory)?;
    assert_eq!(report.uncertified_answers, 0);
    Ok(t)
}

fn continuation(protocol: &str, ending: &str) -> Result<Tape> {
    let original = film(&format!("one-order-{protocol}-{ending}"))?;
    let t = film(&format!("come-back-{protocol}-{ending}"))?;
    // Except for the header and finalization, not even an input id changes.
    let body = 1..original.rows.len() - 1;
    assert_eq!(original.rows[body.clone()], t.rows[body]);

    let recovery = t.rows.iter().find(|r| r.what == "recover").unwrap();
    let saves = &original.projection.persistent[&ZERO];
    assert_eq!(recovery.fields["node"], ZERO.0);
    assert_eq!(recovery.fields["outcome"], "fulfilled");
    assert_eq!(recovery.fields["save_count"], saves.len());
    assert_eq!(
        recovery.fields["save_prefix_sha256"],
        tape::save_prefix_hash(saves)
    );

    // Both lookups take a single return send, not even a reschedule.
    let after = &t.rows[recovery.seq as usize..];
    for r in after.iter().filter(|r| {
        r.what == "dispatch"
            && r.why == "message"
            && r.fields["to"] == ZERO.0
            && r.fields["from"] == OFFICE.0
    }) {
        let answer = &t.projection.answers[&r.get("input_id")?];
        assert!(answer.schedule.is_none());
        assert_eq!(answer.desires.len(), 1);
        assert!(matches!(
            answer.desires[0].1,
            quorum::Desire::Send { to: OFFICE, .. }
        ));
    }
    Ok(t)
}

// Compare events and local times. Host input numbers differ.
fn before_help(t: &Tape) -> Vec<(time::LocalTime, &time::Event)> {
    t.projection
        .timed_inputs
        .values()
        .filter(|i| i.to == ZERO && (31..=35).contains(&i.observed_at.0))
        .map(|i| (i.observed_at, &i.event))
        .collect()
}

#[test]
fn ask_before_help_arrives() -> Result<()> {
    let order = json!({"name":{"customer":"Ada","order":1},"work":"regular"});
    let ticket = json!({"number":1,"order":order});
    for protocol in ["paxos", "raft"] {
        let held = continuation(protocol, "held")?;
        let claim = continuation(protocol, "claim")?;
        assert_eq!(held.projection.tick, 35);
        let events = before_help(&held);
        assert_eq!(events, before_help(&claim));
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].1, &time::Event::Start);
        assert_eq!(
            events[1].1,
            &time::Event::Message {
                from: OFFICE,
                payload: json!({"attempt":8,"lookup":order["name"],"via":OFFICE}),
            }
        );
        let first = &held.projection.persistent[&ADA];
        let second = &claim.projection.persistent[&ADA];
        assert_eq!(first[..2], second[..2]);
        assert_eq!(first[2], json!({"accepted":{"attempt":8,"ticket":ticket}}));
        assert_eq!(
            second[2],
            json!({"unknown":{"attempt":8,"unknown":order["name"]}})
        );
        let old = held
            .projection
            .pending
            .iter()
            .find(|e| e.to == ADA)
            .unwrap();
        assert_eq!(old.from, ZERO);
        assert_eq!(old.payload, json!({"attempt":7,"ticket":ticket}));
        assert!(held.projection.persistent[&OFFICE].is_empty());

        // The difference between the two recovery inputs is exactly
        // one completed page. In particular both contain the protocol
        // records for the order.
        let held_saves = &held.projection.persistent[&ZERO];
        let (page, earlier) = held_saves.split_last().unwrap();
        assert_eq!(page["published"]["ticket"], ticket);
        let recovery = claim.rows.iter().find(|r| r.what == "recover").unwrap();
        assert_eq!(recovery.fields["save_count"], earlier.len());
        assert_eq!(
            recovery.fields["save_prefix_sha256"],
            tape::save_prefix_hash(earlier)
        );

        // The claim-only desk must learn again. Wait for that publication
        // without asking Ada or anyone else to submit more work.
        let repaired = if protocol == "raft" { 53 } else { 44 };
        let mut pages = vec![];
        for r in claim
            .rows
            .iter()
            .filter(|r| r.what == "result" && r.fields["node"] == ZERO.0)
        {
            if r.why == "save"
                && let Some(page) = r.fields["record"].get("published")
            {
                pages.push((r.when, &page["ticket"]));
            }
            if r.why == "send" {
                assert_ne!(r.fields["to"], ADA.0, "old return path");
            }
        }
        if protocol == "raft" {
            assert_eq!(
                pages,
                [(22, &Value::Null), (repaired, &ticket), (53, &Value::Null)]
            );
        } else {
            assert_eq!(pages, [(repaired, &ticket)]);
        }
        assert!(claim.rows.iter().any(|r| r.when == repaired
            && r.what == "result"
            && r.why == "commit"
            && r.fields["node"] == ZERO.0
            && r.fields["slot"] == usize::from(protocol == "raft")
            && r.fields["classification"] == "relearning"));
        assert_eq!(second[3]["checking"]["attempt"], 9);
        assert_eq!(second[4], json!({"accepted":{"attempt":9,"ticket":ticket}}));
    }
    Ok(())
}

#[test]
fn unreadable_is_not_unknown() -> Result<()> {
    // Reject damaged inputs at construction, not by treating them as
    // an empty desk. These are constructor probes, not changes to a tape.
    for p in ["paxos", "raft"] {
        let held = film(&format!("one-order-{p}-held"))?;
        let h = held.projection.header.as_ref().unwrap();
        let spec = h.nodes.iter().find(|s| s.node == ZERO).unwrap();
        let mut saves = held.projection.persistent[&ZERO].clone();
        scenarios::timed_factory(spec, &saves)?;
        saves.last_mut().unwrap()["published"]["ticket"]["number"] = json!(2);
        assert!(scenarios::timed_factory(spec, &saves).is_err());
        saves.last_mut().unwrap()["published"]
            .as_object_mut()
            .unwrap()
            .remove("ticket");
        assert!(scenarios::timed_factory(spec, &saves).is_err());
    }
    Ok(())
}

// This referee knows the one order, not the desk implementation. A live
// claim justifies a new page. Only completed pages cross the restart.
// In particular the projection's final chosen map answers neither question.
fn check_zero(t: &Tape, raft: bool) -> Result<()> {
    let name = json!({"customer":"Ada","order":1});
    let order = json!({"name":name,"work":"regular"});
    let ticket = json!({"order":order,"number":1});
    let command_slot = u64::from(raft);
    let mut claims = std::collections::BTreeSet::new();
    let mut cursor = 0;
    let mut route = None;
    let mut returns = 0;
    for row in &t.rows {
        let f = &row.fields;
        let line = row.seq + 1;
        if row.what == "dispatch"
            && row.why == "message"
            && f["to"] == ZERO.0
            && f["from"] == OFFICE.0
        {
            let attempt = f["message"]["attempt"].as_u64().unwrap();
            assert_eq!(
                f["message"],
                json!({"lookup":name,"via":OFFICE,"attempt":attempt})
            );
            assert!(
                route
                    .replace((row.get::<quorum::InputId>("input_id")?, attempt))
                    .is_none()
            );
        }
        if row.what == "crash" && f["node"] == ZERO.0 {
            claims.clear();
            route = None;
        }
        if row.what != "result" || f["node"] != ZERO.0 || f["outcome"] != "fulfilled" {
            continue;
        }
        match row.why.as_str() {
            "commit" => {
                let slot = f["slot"].as_u64().unwrap();
                let entry = if slot == command_slot {
                    if raft {
                        json!(["cmd", order])
                    } else {
                        order.clone()
                    }
                } else {
                    assert!(raft && matches!(slot, 0 | 2));
                    json!(["noop"])
                };
                assert_eq!(f["entry"], entry);
                claims.insert(slot);
            }
            "save" if f["record"].get("published").is_some() => {
                assert!(
                    claims.remove(&cursor),
                    "line {line}: page without a claim in this life"
                );
                let value = if cursor == command_slot {
                    &ticket
                } else {
                    &Value::Null
                };
                assert_eq!(
                    f["record"],
                    json!({"published":{"slot":cursor,"ticket":value}})
                );
                cursor += 1;
            }
            "send" if f["to"] == OFFICE.0 => {
                let (input, attempt) = route.take().expect("lookup in this life");
                assert_eq!(f["parent_input_id"], input.0);
                let expected = if cursor > command_slot {
                    json!({"attempt":attempt,"ticket":ticket})
                } else {
                    json!({"attempt":attempt,"unknown":name})
                };
                assert_eq!(
                    f["message"], expected,
                    "line {line}: not the local book at send"
                );
                returns += 1;
            }
            "send" if f["to"] == ADA.0 => assert_eq!(f["incarnation"], 0, "revived an old route"),
            _ => (),
        }
    }
    assert!(route.is_none());
    assert!(returns > 0);
    Ok(())
}

// Don't edit the tape. Give the constructor the neighbouring film's
// valid records instead. Even Start must replay; only the lookup exposes
// the missing (or borrowed) page.
#[test]
fn a_readable_book_can_be_the_wrong_book() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let claim = film(&format!("come-back-{protocol}-claim"))?;
        let held = film(&format!("come-back-{protocol}-held"))?;
        for (actual, other) in [(&claim, &held), (&held, &claim)] {
            check_zero(actual, protocol == "raft")?;
            let before = |t: &Tape| {
                let end = t.rows.iter().position(|r| r.what == "recover").unwrap();
                quorum::projection::Projection::from_rows(&t.rows[..end])
                    .unwrap()
                    .persistent
                    .remove(&ZERO)
                    .unwrap()
            };
            let original = before(actual);
            let replacement = before(other);
            let n = original.len().min(replacement.len());
            assert_eq!(original.len().abs_diff(replacement.len()), 1);
            assert_eq!(original[..n], replacement[..n]);
            let lookup = actual
                .rows
                .iter()
                .find(|r| {
                    r.what == "dispatch"
                        && r.why == "message"
                        && r.fields["from"] == OFFICE.0
                        && r.fields["to"] == ZERO.0
                })
                .unwrap();
            let id: quorum::InputId = lookup.get("input_id")?;
            let close = actual
                .rows
                .iter()
                .find(|r| r.what == "close" && r.fields["input_id"] == id.0)
                .unwrap();
            let error = replay::timed(actual, Mode::Strict, |spec, records| {
                if spec.node == ZERO && !records.is_empty() {
                    assert_eq!(records, original);
                    scenarios::timed_factory(spec, &replacement)
                } else {
                    scenarios::timed_factory(spec, records)
                }
            })
            .unwrap_err();
            let expected = format!(
                "line {}: protocol divergence at input {}, desire 0:",
                close.seq + 1,
                id.0
            );
            assert!(error.starts_with(&expected), "{error}");
            println!(
                "{protocol} {} -> {} Saves: {error}",
                original.len(),
                replacement.len()
            );
        }
    }
    Ok(())
}
