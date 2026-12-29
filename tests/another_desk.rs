//! Real retries on a different desk, not lookups by another road.
use quorum::{
    Desire, Incarnation, NodeId, Result,
    projection::{Projection, Tape},
    replay::{self, Mode},
    scenarios, tape,
    time::Event,
};
use serde_json::json;
use std::io;

const ZERO: NodeId = NodeId(0);
const ONE: NodeId = NodeId(1);
const ADA: NodeId = NodeId(3);

#[test]
fn retry_after_restarting_one() -> Result<()> {
    let a1 = json!({"name":{"customer":"Ada","order":1},"work":"regular"});
    let a2 = json!({"name":{"customer":"Ada","order":2},"work":"regular"});
    let ticket = json!({"order":a1,"number":1});
    let retry = json!({"attempt":8,"submit":a1});
    let answer = json!({"attempt":8,"ticket":ticket});
    let next = json!({"attempt":9,"submit":a2});
    for protocol in ["paxos", "raft"] {
        let name = format!("another-desk-{protocol}-retry");
        let s = scenarios::capture(&name, Box::new(io::sink()))?;
        let t = Tape::read(&tape::encode(s.rows()))?;
        let report = replay::timed(&t, Mode::Strict, scenarios::timed_factory)?;
        assert_eq!(report.uncertified_answers, 0);
        let p = &t.projection;
        assert!(p.finalized);

        // One published the ticket in its first life and never again.
        let pages: Vec<_> = t
            .rows
            .iter()
            .filter(|r| r.what == "result" && r.why == "save" && r.fields["node"] == ONE.0)
            .filter_map(|r| {
                let page = r.fields["record"].get("published")?;
                Some((
                    r.when,
                    r.fields["incarnation"].as_u64().unwrap(),
                    page.clone(),
                ))
            })
            .collect();
        if protocol == "raft" {
            assert_eq!(
                pages,
                [
                    (25, 0, json!({"slot":0,"ticket":null})),
                    (56, 0, json!({"slot":1,"ticket":ticket})),
                    (56, 0, json!({"slot":2,"ticket":null})),
                ]
            );
        } else {
            assert_eq!(pages, [(30, 0, json!({"slot":0,"ticket":ticket}))]);
        }

        // What could One have learned after recovery? Through Ada's
        // acceptance it has exactly two turns, Start and the Submit.
        let end = t.rows.partition_point(|r| r.when <= 58);
        let heard = Projection::from_rows(&t.rows[..end])?;
        for peer in [ZERO, NodeId(2)] {
            assert!(heard.partitions[&(ONE, peer)] > p.tick);
            assert!(heard.partitions[&(peer, ONE)] > p.tick);
        }
        let turns: Vec<_> = heard
            .timed_inputs
            .values()
            .filter(|i| i.to == ONE && heard.answers[&i.input_id].incarnation == Incarnation(1))
            .collect();
        assert_eq!(turns.len(), 2);
        assert_eq!(turns[0].event, Event::Start);
        assert_eq!(
            turns[1].event,
            Event::Message {
                from: ADA,
                payload: retry.clone()
            }
        );
        let turn = &heard.answers[&turns[1].input_id];
        assert_eq!(turn.schedule, None);
        assert_eq!(turn.desires.len(), 1);
        assert_eq!(
            turn.desires[0].1,
            Desire::Send {
                to: ADA,
                message: answer.clone()
            }
        );

        let arrivals: Vec<_> = t
            .rows
            .iter()
            .filter(|r| r.what == "dispatch" && r.why == "message" && r.fields["to"] == ADA.0)
            .map(|r| {
                (
                    r.when,
                    r.fields["from"].as_i64().unwrap(),
                    r.fields["from_incarnation"].as_u64().unwrap(),
                    r.fields["message"]["attempt"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(arrivals, [(58, 1, 1, 8), (90, 0, 0, 7), (97, 0, 1, 9)]);
        let mut notes = vec![
            json!({"asked":{"attempt":7,"submit":a1}}),
            json!({"retrying":{"at":1,"request":retry}}),
            json!({"accepted":answer}),
            json!({"asked":next}),
        ];
        assert_eq!(heard.persistent[&ADA], notes);

        // Zero's original letter arrived, but A2 hasn't reached Zero.
        let end = t.rows.partition_point(|r| r.when <= 90);
        let late = Projection::from_rows(&t.rows[..end])?;
        notes.push(json!({"duplicate":{"attempt":7,"ticket":ticket}}));
        assert_eq!(late.persistent[&ADA], notes);
        let mail: Vec<_> = late.pending.iter().filter(|e| e.from == ADA).collect();
        assert_eq!(mail.len(), 1);
        assert_eq!(
            (mail[0].to, mail[0].send_tick, &mail[0].payload),
            (ZERO, 58, &next)
        );
        assert_eq!(late.partitions[&(ADA, ZERO)], 94);
        assert!(!t.rows.iter().any(|r| r.what == "external" && r.when > 58));
        notes.push(json!({"accepted":{"attempt":9,"ticket":{"order":a2,"number":2}}}));
        assert_eq!(p.persistent[&ADA], notes);
    }
    Ok(())
}
