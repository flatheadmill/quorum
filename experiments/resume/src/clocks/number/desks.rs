//! Two desks. The same order book, for different reasons.
use super::*;
use quorum::{
    raft,
    tape::{Header, NodeSpec, WorldConfig},
    vote,
};

fn copies_on_disk(s: &Simulator) -> Vec<i32> {
    let mut found = vec![];
    for (id, disk) in s.persistent() {
        let mut log = vec![];
        for r in disk {
            match r["record"].as_str().unwrap() {
                "log_append" => log.push(r),
                "log_truncate" => log.truncate(r["len"].as_u64().unwrap() as usize),
                "cleared_vote" | "current_term" | "voted_for" => (),
                _ => panic!("unexpected record {r}"),
            }
        }
        if let Some(first) = log.first() {
            assert_eq!(first["entry"], ask("Ada", 1));
            assert_eq!(first["term"], 1);
            found.push(id.0);
        }
    }
    found
}
fn open_raft(copies: usize, away: bool) -> Result<Simulator> {
    let nodes = [NodeId(0), NodeId(1), NodeId(2)];
    let specs = nodes
        .iter()
        .zip([5, 18, 50])
        .map(|(&node, timeout)| NodeSpec {
            node,
            algorithm: "raft".into(),
            config: json!({"count":3,"election_timeout":timeout}),
        })
        .collect();
    let mut h = Header::new(
        "two-desks",
        42,
        WorldConfig {
            base_latency: 1,
            jitter: 0,
            tick_interval: 1,
            deadlock_threshold: 200,
        },
        specs,
        nodes.to_vec(),
    );
    h.schema = 2;
    let mut s = Simulator::new(h, Box::new(io::sink()), scenarios::factory)?;
    s.spawn_all()?;
    let zero = NodeId(0);
    assert!(s.run(9)?);
    // Save, Send to One, Send to Two. An escaped message can outlive Zero.
    s.arm_crash(zero, s.next_input_id(), copies)?;
    s.client_message(zero, raft::propose(ask("Ada", 1)))?;
    assert!(s.run(12)?);
    assert_eq!(copies_on_disk(&s), (0..copies as i32).collect::<Vec<_>>());
    if !away {
        s.recover(zero)?;
    }
    Ok(s)
}

fn through_bob(copies: usize, away: bool) -> Result<(Simulator, NodeId)> {
    let mut s = open_raft(copies, away)?;
    assert!(s.run(34)?);
    let leader = if away { NodeId(1) } else { NodeId(0) };
    let expected = match (copies, away) {
        (0, _) => vec![],
        (1, true) => vec![0], // the only copy is still down
        _ => vec![0, 1, 2],
    };
    assert_eq!(copies_on_disk(&s), expected);
    assert!(s.chosen().values().all(|v| v.is_empty()));
    s.client_message(leader, raft::propose(ask("Bob", 1)))?;
    assert!(s.run(38)?);
    assert_eq!(
        s.chosen()[&leader].last_key_value().unwrap().1,
        &ask("Bob", 1)
    );
    Ok((s, leader))
}

fn raft_desk(copies: usize, away: bool) -> Result<Tape> {
    let (mut s, leader) = through_bob(copies, away)?;
    s.client_message(leader, raft::propose(ask("Ada", 1)))?;
    if away {
        s.recover(NodeId(0))?;
    }
    check_raft(s, leader)
}

fn check_raft(mut s: Simulator, leader: NodeId) -> Result<Tape> {
    assert!(s.run(52)?);
    s.finalize("horizon")?;
    s.check_projection()?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(
        replay::replay(&t, Mode::Strict, scenarios::factory)?.uncertified_answers,
        0
    );
    vote::verify(&t)?;
    let grant = t
        .rows
        .iter()
        .find(|r| {
            r.what == "dispatch"
                && r.why == "message"
                && r.fields["message"]
                    == json!({"term":2,"type":"request_vote_response","vote_granted":true})
        })
        .unwrap();
    assert_eq!(grant.get::<NodeId>("to")?, leader);
    assert_eq!(grant.get::<NodeId>("from")?, NodeId(leader.0 + 1));
    Ok(t)
}

#[test]
fn two_desks() -> Result<()> {
    let out = env::var_os("DESKS_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    for n in 0..=2 {
        for away in [false, true] {
            let r = raft_desk(n, away)?;
            let mut p = line(n, away, None)?;
            let old: Vec<_> = p
                .persistent()
                .iter()
                .filter(|(_, records)| {
                    records.iter().any(|r| {
                        r["record"] == "accepted"
                            && r["ballot"] == json!([2, 0])
                            && r["value"] == ask("Ada", 1)
                    })
                })
                .map(|(node, _)| node.0)
                .collect();
            assert_eq!(old, (1..=n as i32).collect::<Vec<_>>());
            assert!(p.run(11)?);
            assert_eq!(
                p.chosen()[&NodeId(0)].last_key_value().unwrap().1,
                &ask("Bob", 1)
            );
            p.client_message(NodeId(0), propose(ask("Ada", 1)))?;
            let p = finish(p, 1..=3)?;
            examine(&p);
            let chair = Life::read(&p, 0, 1, true);
            let pair: Vec<_> = promises(&chair.inputs, [3, 0])
                .iter()
                .take(2)
                .map(|p| p.1)
                .collect();
            assert_eq!(pair, if away { [2, 3] } else { [1, 2] });
            let expected = if n == 2 || (n == 1 && !away) {
                vec![ask("Ada", 1), ask("Bob", 1), ask("Ada", 1)]
            } else {
                vec![ask("Bob", 1), ask("Ada", 1)]
            };
            for (algorithm, t, learners) in [("raft", &r, 3), ("paxos", &p, 4)] {
                for id in 0..learners {
                    // Same reader for every learner. No sorting a hole away.
                    let prefix = after_bob::counter(t, id);
                    assert_eq!(prefix.values().cloned().collect::<Vec<_>>(), expected);
                }
                write(
                    dir,
                    &format!("{algorithm}-{n}-{away}.jsonl"),
                    &tape::encode(&t.rows),
                );
            }
            let order = &p.projection.chosen[&NodeId(0)];
            let names: Vec<_> = order
                .values()
                .map(|v| v["customer"].as_str().unwrap())
                .collect();
            println!(
                "{n} old copies, {}: both desks {} -> {:?}",
                if away { "other pair" } else { "first pair" },
                names.join(" "),
                tickets(order)
            );
        }
    }
    Ok(())
}

mod missing_pages;
mod second_copy;
