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
