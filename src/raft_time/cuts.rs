//! Crash sweeps on actual generated responses. No wire injection.
use super::cases;
use crate::{
    NodeId, Simulator,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape,
};
use serde_json::json;

#[test]
fn election_and_leadership_escape_only_after_durable_prefixes() {
    let a = NodeId(0);
    for (when, kind, order) in [
        (
            18,
            "pre_vote_response",
            &["save", "save", "send", "send", "schedule"][..],
        ),
        (
            20,
            "request_vote_response",
            &["save", "send", "send", "schedule"][..],
        ),
    ] {
        for cut in 0..=order.len() + 1 {
            let mut w = Simulator::timed(
                cases::header("R.idle.0000").unwrap(),
                Box::new(std::io::sink()),
                scenarios::timed_factory,
            )
            .unwrap();
            w.spawn_all().unwrap();
            w.run(when - 1).unwrap();
            let id = w.next_input_id();
            w.arm_crash(a, id, cut).unwrap();
            if cut > order.len() {
                assert!(w.step().unwrap_err().contains("exceeds"));
                continue;
            }
            w.step().unwrap();
            let r = w
                .rows()
                .iter()
                .find(|r| r.what == "dispatch" && r.fields["input_id"] == json!(id))
                .unwrap();
            assert_eq!((r.when, &r.fields["message"]["type"]), (when, &json!(kind)));
            let effects = w
                .rows()
                .iter()
                .filter(|r| r.what == "result" && r.fields["parent_input_id"] == json!(id))
                .collect::<Vec<_>>();
            assert!(
                effects
                    .iter()
                    .map(|r| r.why.as_str())
                    .eq(order[..cut].iter().copied())
            );
            let crash = w.rows().iter().find(|r| r.what == "crash").unwrap();
            assert_eq!(crash.fields["cut"]["input_id"], json!(id));
            assert_eq!(crash.fields["cut"]["completed_results"], cut);
            assert_eq!(
                crash.fields["abandoned_desires"].as_array().unwrap().len(),
                order.len() - cut
            );
            assert_eq!(w.live_incarnation(a), None);
            let records = w.persistent()[&a].clone();
            let expected = [
                json!({"record":"current_term","term":1}),
                json!({"record":"voted_for","term":1,"voted_for":0}),
                json!({"record":"tagged_log_append","term":1,"entry":["noop"]}),
            ];
            assert_eq!(
                records,
                expected[..if when == 18 {
                    cut.min(2)
                } else {
                    2 + cut.min(1)
                }]
            );
            w.recover(a).unwrap();
            assert_eq!(w.persistent()[&a], records);
            let start = w.rows().last().unwrap();
            assert_eq!(start.why, "schedule");
            assert_eq!(start.fields["deadline"], when + 16);
            w.run(when + 4).unwrap();
            assert!(!w.rows().iter().any(|r| r.when > when
                && r.what == "result"
                && r.why == "send"
                && r.fields["node"] == 0
                && r.fields["message"]["type"] == "append_entries"));
            w.finalize("horizon").unwrap();
            let t = Tape::read(&tape::encode(w.rows())).unwrap();
            assert_eq!(
                replay::timed(&t, Mode::Strict, scenarios::timed_factory)
                    .unwrap()
                    .uncertified_answers,
                0
            );
        }
    }
}
