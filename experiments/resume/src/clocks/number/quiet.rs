//! Are the missing pages a property of the old Tick contract?
use super::*;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Ending {
    Quiet,
    More,
    Failover,
}
use Ending::*;

fn order(raft: bool, who: &str) -> V {
    if raft {
        ask(who, 1)
    } else {
        propose(ask(who, 1))
    }
}

fn start(raft: bool, first: &str) -> Result<Simulator> {
    let mut h = scenarios::header(if raft { "R.stale.0000" } else { "P.cold.0000" })?;
    h.scenario = "quiet-shelf".into();
    let mut s = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory)?;
    s.spawn_all()?;
    assert!(s.run(24)?);
    s.crash(NodeId(2))?;
    s.client_message(NodeId(0), order(raft, first))?;
    Ok(s)
}

fn film(raft: bool, ending: Ending, first: &str) -> Result<Tape> {
    let mut s = start(raft, first)?;
    let zero = NodeId(0);
    assert!(s.run(32)?);
    s.recover(NodeId(2))?;
    assert!(s.run(48)?);
    s.client_message(zero, order(raft, "Bob"))?;
    assert!(s.run(60)?);
    match ending {
        Failover => s.crash(zero)?,
        More => s.client_message(zero, order(raft, "Cy"))?,
        Quiet => (),
    }
    assert!(s.run(140)?);
    close_film(s)
}

fn close_film(mut s: Simulator) -> Result<Tape> {
    s.finalize("horizon")?;
    s.check_projection()?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    assert_eq!(
        replay::timed(&t, Mode::Strict, scenarios::timed_factory)?.uncertified_answers,
        0
    );
    Ok(t)
}

mod letter;

// No sender's intentions, no host reports about undelivered mail. Keep
// even global sequence numbers on the rows that reach Two's boundary.
fn desk(t: &Tape) -> Vec<V> {
    desks(t, &[2])
}

fn desks(t: &Tape, ids: &[i32]) -> Vec<V> {
    t.rows
        .iter()
        .filter(|r| match r.what.as_str() {
            "dispatch" | "arrive" => ids.contains(&r.get::<i32>("to").unwrap()),
            "spawn" | "crash" | "recover" | "desire" | "close" | "attempt" | "result" => {
                ids.contains(&r.get::<i32>("node").unwrap())
            }
            _ => false,
        })
        .map(|r| json!(r))
        .collect()
}

#[test]
fn quiet_shelf() -> Result<()> {
    let out = env::var_os("SHELF_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    for raft in [false, true] {
        let algorithm = if raft { "raft" } else { "paxos" };
        for ending in [Quiet, More, Failover] {
            let mut desks = vec![];
            for first in ["Ada", "Bob"] {
                let t = film(raft, ending, first)?;
                write(
                    dir,
                    &format!("{algorithm}-{ending:?}-{first}.jsonl"),
                    &tape::encode(&t.rows),
                );
                let view = desk(&t);
                let claims: Vec<_> = view
                    .iter()
                    .filter(|r| {
                        r["what"] == "result" && r["why"] == "commit" && r["outcome"] == "fulfilled"
                    })
                    .map(|r| r["slot"].as_u64().unwrap())
                    .collect();
                // One holds a complete book. Don't lend it to Two.
                let log = after_bob::counter(&t, 1);
                let mut orders = vec![ask(first, 1), ask("Bob", 1)];
                if ending == More {
                    orders.push(ask("Cy", 1));
                }
                let mut expected = orders.clone();
                if raft {
                    expected = orders.iter().map(|v| json!(["cmd", v])).collect();
                    expected.insert(0, json!(["noop"]));
                    if ending == Failover {
                        expected.push(json!(["noop"]));
                    }
                }
                assert_eq!(log.values().cloned().collect::<Vec<_>>(), expected);
                // Check slot continuity before stripping Raft’s no-ops.
                let commands = log
                    .values()
                    .filter_map(|v| {
                        if !raft {
                            Some(v.clone())
                        } else if v == &json!(["noop"]) {
                            None
                        } else {
                            Some(v[1].clone())
                        }
                    })
                    .enumerate()
                    .map(|(i, v)| (Slot(i as u64), v))
                    .collect();
                let bob = tickets(&commands)[1];
                assert_eq!(bob, if first == "Ada" { 2 } else { 1 });
                let slots = match (raft, ending) {
                    (false, Quiet) => vec![1],
                    (false, More) => vec![1, 2],
                    (false, Failover) => vec![1, 0],
                    (true, Quiet) => vec![0, 1, 2],
                    (true, _) => vec![0, 1, 2, 3],
                };
                assert_eq!(claims, slots);
                for &slot in &claims {
                    assert_eq!(
                        t.projection.chosen[&NodeId(2)][&Slot(slot)],
                        log[&Slot(slot)]
                    );
                }
                println!("{algorithm} {ending:?} {first}: Bob {bob}, Two sees slots {claims:?}");
                desks.push(view);
            }
            if !raft && ending != Failover {
                assert!(desks[0] == desks[1]);
                println!("Two's complete endpoint rows agree.");
            } else {
                let (a, b) = desks[0]
                    .iter()
                    .zip(&desks[1])
                    .find(|(a, b)| a != b)
                    .unwrap();
                for row in [a, b] {
                    assert_eq!(row["what"], "arrive");
                    assert_eq!(row["when"], if raft { 33 } else { 83 });
                    assert_eq!(
                        row["message"]["type"],
                        if raft { "append_entries" } else { "accept" }
                    );
                }
                println!(
                    "First difference at {}: {}",
                    a["when"], a["message"]["type"]
                );
            }
        }
    }
    Ok(())
}
mod abandon;
mod may_forget;
mod old_ticket;
