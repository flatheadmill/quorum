//! A certificate tells you what was chosen. Does it also date the choice?
use super::*;
use quorum::{
    Simulator,
    multi_paxos::propose,
    replay::{self, Mode},
    scenarios,
};

pub(super) fn film(first: i32, last: i32) -> Result<Tape> {
    let mut h = replacement_paxos::header("paxos-volatile-ready")?;
    h.scenario = "before-my-time".into();
    let mut sim = Simulator::new(h, Box::new(io::sink()), scenarios::factory)?;
    sim.spawn_all()?;
    sim.crash(NodeId(4))?;
    sim.crash(NodeId(5))?;
    assert!(sim.run(3)?);
    let zero = NodeId(0);
    // Hold one Accept across the restart. The other follows One at tick 4.
    sim.partition(zero, NodeId(last), 3)?;
    sim.arm_crash(zero, sim.next_input_id(), 3)?;
    sim.client_message(zero, propose(json!(OLD)))?;
    sim.arm_crash(
        NodeId(first),
        InputId(sim.next_input_id().0 + 1),
        usize::from(first == 3),
    )?;
    assert!(sim.run(4)?);
    // Three always saves. Two never does. Both die before replying.
    // One's reply arrives while Zero is down.
    assert!(sim.run(5)?);
    sim.recover(zero)?;
    sim.client_message(zero, propose(json!(NEW)))?;
    sim.arm_crash(NodeId(last), sim.next_input_id(), usize::from(last == 3))?;
    assert!(sim.run(6)?);
    sim.recover(NodeId(2))?;
    sim.recover(NodeId(3))?;
    assert!(sim.run(15)?);
    sim.finalize("horizon")?;
    sim.check_projection()?;
    let t = Tape::read(&tape::encode(sim.rows()))?;
    assert_eq!(
        replay::replay(&t, Mode::Strict, scenarios::factory)?.uncertified_answers,
        0
    );
    Ok(t)
}

fn check(t: &Tape, expected: u64) -> Life {
    let report = paxos_account::examine(&tape::encode(&t.rows));
    assert!(report["world"]["error"].is_null());
    assert!(
        report["obligations"]
            .as_array()
            .unwrap()
            .iter()
            .all(|o| o["verdict"] != "violated")
    );
    let choice = report["choices"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["ballot"] == json!([2, 0]) && c["slot"] == 0 && c["value"] == OLD)
        .unwrap();
    let votes: Vec<_> = t
        .rows
        .iter()
        .enumerate()
        .filter(|(_, r)| {
            let f = &r.fields;
            r.what == "result"
                && r.why == "save"
                && f["outcome"] == "fulfilled"
                && f["record"] == json!({"record":"accepted","slot":0,"ballot":[2,0],"value":OLD})
        })
        .map(|(i, r)| (i + 1, r.when, r.fields["node"].clone()))
        .collect();
    assert_eq!(votes.len(), 2);
    assert_eq!(votes[0].2, 1);
    assert_eq!(votes[1].2, 3);
    assert_eq!(votes[1].1, expected);
    assert_eq!(choice["first_quorum_line"], votes[1].0);
    let birth = t
        .rows
        .iter()
        .find(|r| r.what == "recover" && r.fields["node"] == 0)
        .unwrap();
    assert_eq!(birth.when, 5);
    let life = Life::read(t, 0, 1, true);
    assert!(matches!(&life.inputs[0],Input::Client{payload,..} if *payload==propose(json!(NEW))));
    let request = t
        .rows
        .iter()
        .find(|r| r.what == "dispatch" && r.fields["input_id"] == json!(life.inputs[0].input_id()))
        .unwrap();
    assert_eq!(request.when, 5);

    // The replacement actually receives both witnesses, not just an
    // indistinguishable pair of incomplete reports.
    let reports = promises(&life.inputs, [3, 0]);
    let old = json!([{"slot":0,"ballot":[2,0],"value":OLD}]);
    assert_eq!(
        reports
            .iter()
            .map(|(_, id, entries)| (*id, *entries))
            .collect::<Vec<_>>(),
        [(1, &old), (2, &json!([])), (3, &old)]
    );
    println!(
        "One + Three choose at tick {} (line {}); Zero returns and receives new work at 5",
        votes[1].1, votes[1].0
    );
    life
}

#[test]
fn before_my_time() -> Result<()> {
    let early = film(3, 2)?;
    let late = film(2, 3)?;
    let a = check(&early, 4);
    let b = check(&late, 6);
    assert_eq!(early.projection.persistent, late.projection.persistent);
    let suffix = |t: &Tape| {
        let i = t.rows.iter().position(|r| r.when == 7).unwrap();
        tape::encode(&t.rows[i..])
    };
    assert!(suffix(&early) == suffix(&late));
    if let Some(out) = env::var_os("BEFORE_OUT") {
        let out = Path::new(&out);
        fs::create_dir(out).unwrap();
        for (name, t) in [("early.jsonl", &early), ("late.jsonl", &late)] {
            fs::write(out.join(name), tape::encode(&t.rows)).unwrap();
        }
    }
    assert_eq!(
        serde_json::to_vec(&a).unwrap(),
        serde_json::to_vec(&b).unwrap()
    );
    println!("Every local save stream and the complete replacement portrait history agree.");
    Ok(())
}
