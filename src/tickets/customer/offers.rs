//! The negative belongs to one offer, not to the name.
use super::*;
use crate::{Desire, projection::Projection, scenarios, time::Node};
use serde_json::json;

const ADA: NodeId = NodeId(3);
const ZERO: NodeId = NodeId(0);

#[test]
fn reopen_between_the_two_answers() -> Result<()> {
    for protocol in ["paxos", "raft"] {
        let name = format!("competing-offers-{protocol}-together");
        let s = scenarios::capture(&name, Box::new(std::io::sink()))?;
        let rows = s.rows();
        let cut = rows
            .iter()
            .position(|r| {
                r.what == "result"
                    && r.why == "save"
                    && r.fields["node"] == ADA.0
                    && r.fields["record"].get("refused").is_some()
            })
            .unwrap()
            + 1;
        let prefix = Projection::from_rows(&rows[..cut])?;
        let mut pad = open(ZERO, &prefix.persistent[&ADA])?;
        assert_eq!(pad.orders.len(), 1);
        let entry = pad.orders.values().next().unwrap();
        assert!(entry.ticket.is_none());
        assert_eq!(entry.refused, BTreeSet::from(["rush".to_string()]));
        assert_eq!(pad.pending.keys().copied().collect::<Vec<_>>(), [7]);

        // Feed the actual next dispatch in the same delivery batch to
        // the rebuilt customer, not a decision copied from the future.
        let next = rows[cut..]
            .iter()
            .find(|r| r.what == "dispatch" && r.fields["to"] == ADA.0)
            .unwrap();
        assert_eq!(next.when, rows[cut - 1].when);
        let mut out = vec![];
        assert_eq!(
            pad.receive(&mut Context::new(ADA, &mut out), &next.timed_input()?),
            None
        );
        let record = s.persistent()[&ADA][3].clone();
        assert_eq!(record["accepted"]["ticket"]["number"], 1);
        assert_eq!(out, [Desire::Save { record }]);
        assert!(pad.pending.is_empty());
        open(ZERO, &s.persistent()[&ADA])?;
    }
    Ok(())
}

#[test]
fn one_name_does_not_make_the_attempts_interchangeable() -> Result<()> {
    let s = scenarios::capture("competing-offers-paxos-together", Box::new(std::io::sink()))?;
    let notes = &s.persistent()[&ADA];
    let mut pad = open(ZERO, &notes[..2])?;
    let mut refusal = notes[2]["refused"].clone();
    let mut ticket = notes[3]["accepted"].clone();
    refusal["attempt"] = json!(7);
    ticket["attempt"] = json!(8);
    for wrong in [&refusal, &ticket] {
        let decision = pad.decide(Answer::deserialize(wrong).unwrap())?;
        assert!(matches!(decision, Note::Misaddressed { .. }));
        pad.remember(&decision)?;
    }
    assert_eq!(pad.pending.len(), 2);

    // Even with no ticket yet, a refused offer cannot later get one.
    let mut pad = open(ZERO, &notes[..3])?;
    let rush = &refusal["conflict"];
    let short = Prompt::deserialize(json!({"retry":rush["name"],"at":0})).unwrap();
    assert!(pad.prompt(short).is_err());
    let explicit = Prompt::deserialize(json!({"retry":rush,"at":0})).unwrap();
    pad.remember(&pad.prompt(explicit)?)?;
    ticket["attempt"] = json!(9);
    ticket["ticket"]["order"] = rush.clone();
    assert!(pad.decide(Answer::deserialize(&ticket).unwrap()).is_err());
    refusal["attempt"] = json!(9);
    assert!(matches!(
        pad.decide(Answer::deserialize(&refusal).unwrap())?,
        Note::RepeatedRefusal(_)
    ));
    Ok(())
}

#[test]
fn a_lookup_can_find_either_offer_but_not_invent_a_third() -> Result<()> {
    let s = scenarios::capture("competing-offers-paxos-together", Box::new(std::io::sink()))?;
    let mut notes = s.persistent()[&ADA][..2].to_vec();
    let name = json!({"customer":"Ada","order":1});
    notes.push(json!({"checking":{"attempt":9,"lookup":name,"via":4}}));
    let pad = open(ZERO, &notes)?;
    let ticket =
        |work| json!({"attempt":9,"ticket":{"number":1,"order":{"name":name,"work":work}}});
    for work in ["regular", "rush"] {
        let reply = Answer::deserialize(ticket(work)).unwrap();
        assert!(matches!(pad.decide(reply)?, Note::Accepted(_)));
    }
    let other = ticket("never-offered");
    let answer = Answer::deserialize(&other).unwrap();
    let decision = pad.decide(answer)?;
    assert!(matches!(decision, Note::Misaddressed { .. }));
    notes.push(serde_json::to_value(decision).unwrap());
    assert!(open(ZERO, &notes)?.pending.contains_key(&9));
    *notes.last_mut().unwrap() = json!({"accepted":other});
    assert!(open(ZERO, &notes).is_err());
    Ok(())
}
