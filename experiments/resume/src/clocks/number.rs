//! A customer asks again after silence. Another customer got in between.
use super::*;

fn ask(name: &str, order: u64) -> V {
    json!({"customer":name,"order":order,"request":"take a number"})
}

fn film(old_votes: usize, late: bool, last: V) -> Result<Tape> {
    finish(line(old_votes, late, Some(last))?, 1..=3)
}

fn line(old_votes: usize, late: bool, last: Option<V>) -> Result<Simulator> {
    queue(old_votes, late, "Ada", "Bob", last)
}

fn queue(
    old_votes: usize,
    late: bool,
    first: &str,
    second: &str,
    last: Option<V>,
) -> Result<Simulator> {
    let mut h = replacement_paxos::header("paxos-volatile-ready")?;
    h.scenario = "take-a-number".into();
    let mut s = Simulator::new(h, Box::new(io::sink()), scenarios::factory)?;
    s.spawn_all()?;
    s.crash(NodeId(4))?;
    s.crash(NodeId(5))?;
    assert!(s.run(3)?);
    let zero = NodeId(0);
    s.partition(zero, NodeId(2), 2)?;
    s.arm_crash(zero, s.next_input_id(), 2)?;
    s.client_message(zero, propose(ask(first, 1)))?;
    for id in 1..=2 {
        s.arm_crash(
            NodeId(id),
            s.next_input_id(),
            usize::from(old_votes >= id as usize),
        )?;
        assert!(s.run(3 + id as u64)?);
    }
    s.recover(zero)?;
    s.client_message(zero, propose(ask(second, 1)))?;
    if let Some(last) = last {
        s.client_message(zero, propose(last))?;
    }
    s.recover(NodeId(1))?;
    s.recover(NodeId(2))?;
    if late {
        s.partition(NodeId(1), zero, 4)?;
    }
    Ok(s)
}

// A reader of a completed prefix, not a claim of application on the tape.
// Rebuild the desk from nothing: ticket numbers count distinct orders,
// not slots, proposals, or customer names.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Order {
    customer: String,
    order: u64,
    request: String,
}

fn tickets(entries: &BTreeMap<Slot, V>) -> Vec<usize> {
    let mut issued = BTreeMap::new();
    let mut answers = vec![];
    for (i, (slot, value)) in entries.iter().enumerate() {
        assert_eq!(slot.0, i as u64, "no skipping holes");
        let order: Order = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(order.request, "take a number");
        let next = issued.len() + 1;
        answers.push(*issued.entry((order.customer, order.order)).or_insert(next));
    }
    answers
}

#[test]
fn take_a_number() -> Result<()> {
    let out = env::var_os("NUMBER_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    let ada = ask("Ada", 1);
    let bob = ask("Bob", 1);
    for n in 0..=2 {
        let mut seen = None;
        for late in [false, true] {
            let t = film(n, late, ada.clone())?;
            let report = examine(&t);
            let first = &t.projection.chosen[&NodeId(0)];
            let chair = Life::read(&t, 0, 1, true);
            let ps = promises(&chair.inputs, [3, 0]);
            let quorum: Vec<_> = ps.iter().take(2).map(|p| p.1).collect();
            assert_eq!(quorum, if late { [2, 3] } else { [1, 2] });
            let reports: BTreeMap<_, _> = ps
                .iter()
                .map(|(_, voter, v)| (*voter, (*v).clone()))
                .collect();
            assert_eq!(ps.len(), 3);
            assert_eq!(reports.len(), 3);
            if let Some(early) = seen.replace(reports.clone()) {
                assert_eq!(early, reports);
            }
            let old: Vec<_> = t
                .rows
                .iter()
                .filter(|r| {
                    r.what == "result"
                        && r.why == "save"
                        && r.fields["outcome"] == "fulfilled"
                        && r.fields["record"]["record"] == "accepted"
                        && r.fields["record"]["ballot"] == json!([2, 0])
                })
                .map(|r| r.fields["node"].as_u64().unwrap() as usize)
                .collect();
            assert_eq!(old, (1..=n).collect::<Vec<_>>());
            let adopted = n == 2 || (n == 1 && !late);
            let expected = if adopted {
                vec![&ada, &bob, &ada]
            } else {
                vec![&bob, &ada]
            };
            let names: Vec<_> = first
                .values()
                .map(|v| v["customer"].as_str().unwrap())
                .collect();
            println!(
                "{n} old votes, first promises {quorum:?}: {} -> {:?}",
                names.join(" "),
                tickets(first)
            );
            assert_eq!(first.values().collect::<Vec<_>>(), expected);
            assert_eq!(
                tickets(first),
                if adopted { vec![1, 2, 1] } else { vec![1, 2] }
            );
            assert_eq!(
                report["choices"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["ballot"] == json!([2, 0])),
                n == 2
            );
            for id in 1..=3 {
                assert_eq!(&t.projection.chosen[&NodeId(id)], first);
            }
            write(
                dir,
                &format!("votes-{n}-late-{late}.jsonl"),
                &tape::encode(&t.rows),
            );
        }
    }
    let second = film(2, false, ask("Ada", 2))?;
    write(dir, "second-order.jsonl", &tape::encode(&second.rows));
    examine(&second);
    assert_eq!(tickets(&second.projection.chosen[&NodeId(0)]), [1, 2, 3]);
    Ok(())
}

mod after_bob;
mod desks;
mod quiet;
