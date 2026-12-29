//! What if Bob could know his number before Ada tried again?
use super::*;

// No reply event. Read only fulfilled local Commits, not all the
// world's choices and not an answer reconstructed at a later desk.
pub(super) fn counter(t: &Tape, who: i32) -> BTreeMap<Slot, V> {
    let mut log = BTreeMap::new();
    for r in &t.rows {
        if r.what == "result" && r.why == "commit" && r.fields["node"] == who {
            assert_eq!(r.fields["outcome"], "fulfilled");
            let slot: Slot = r.get("slot").unwrap();
            assert_eq!(slot.0, log.len() as u64);
            assert!(log.insert(slot, r.fields["entry"].clone()).is_none());
        }
    }
    log
}

fn reopen(votes: usize, late: bool, orders: &[u64]) -> Result<Tape> {
    let mut s = line(votes, late, None)?;
    assert!(s.run(10)?);
    let [zero, one, two, three, five] = [0, 1, 2, 3, 5].map(NodeId);
    let prefix = &s.chosen()[&zero];
    assert_eq!(prefix.last_key_value().unwrap().1, &ask("Bob", 1));
    assert_eq!(s.pending().len(), 4 * prefix.len());
    assert!(s.pending().iter().all(|e| e.payload["type"] == "chosen"));
    // Stop everyone before even one announcement gets through.
    for id in [zero, one, two, three] {
        s.crash(id)?;
    }
    assert!(s.run(11)?);
    assert!(s.pending().is_empty());
    for id in [one, two, three, five] {
        s.recover(id)?;
    }
    assert!(s.run(16)?);
    for &order in orders {
        s.client_message(five, propose(ask("Ada", order)))?;
        assert!(s.run(s.tick() + 4)?);
    }
    assert!(s.run(27)?);
    finalize(s)
}

// An observer keeps even the third letter. The campaign doesn't.
// With one old vote, which pair arrives first? When can the observer
// exclude a win at [2,0], relative to the new offer and the next vote?
fn empty_pair(t: &Tape, late: bool) {
    let chair = Life::read(t, 0, 1, true);
    let ps = promises(&chair.inputs, [3, 0]);
    assert_eq!(ps.len(), 3);
    let order: Vec<_> = ps.iter().map(|p| p.1).collect();
    assert_eq!(order, if late { [2, 3, 1] } else { [1, 2, 3] });
    for &(_, voter, entries) in &ps {
        if voter == 1 {
            assert_eq!(
                entries,
                &json!([{"slot":0, "ballot":[2,0], "value":ask("Ada", 1)}])
            );
        } else {
            assert_eq!(entries, &json!([]));
        }
    }
    let third = ps[2].0;
    assert!(chair.answers[third].is_empty());
    assert_eq!(chair.states[third], chair.states[third + 1]);
    let id = chair.inputs[ps[if late { 1 } else { 2 }].0].input_id();
    let loss = t
        .rows
        .iter()
        .position(|r| r.what == "dispatch" && r.fields["input_id"] == json!(id))
        .unwrap();
    let offer = t
        .rows
        .iter()
        .position(|r| {
            r.what == "desire"
                && r.why == "send"
                && r.fields["message"]["type"] == "accept"
                && r.fields["message"]["ballot"] == json!([3, 0])
        })
        .unwrap();
    let vote = t
        .rows
        .iter()
        .position(|r| {
            r.what == "result"
                && r.why == "save"
                && r.fields["outcome"] == "fulfilled"
                && r.fields["record"]["record"] == "accepted"
                && r.fields["record"]["ballot"] == json!([3, 0])
        })
        .unwrap();
    assert_eq!(loss < offer, late);
    assert!(loss < vote && offer < vote);
    println!(
        "  empty pair {}, new offer {}, first new vote {}",
        loss + 1,
        offer + 1,
        vote + 1
    );
}

#[test]
fn after_bob() -> Result<()> {
    let out = env::var_os("AFTER_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    let mut lives = BTreeMap::new();
    // The one-vote pair plus a control for each result at Bob's desk.
    for (votes, late) in [(1, false), (1, true), (2, false), (0, true)] {
        let first = votes == 2 || (votes == 1 && !late);
        let mut common = None;
        for (name, orders) in [("quiet", &[][..]), ("retry", &[1]), ("another", &[2, 1])] {
            let t = reopen(votes, late, orders)?;
            let film = format!("{votes}-{}-{name}", if late { "late" } else { "early" });
            write(dir, &format!("{film}.jsonl"), &tape::encode(&t.rows));
            let report = examine(&t);
            let old = report["choices"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["ballot"] == json!([2, 0]));
            assert_eq!(old, votes == 2);
            if votes == 1 {
                empty_pair(&t, late);
            }
            let cut = t.rows.partition_point(|r| r.when <= 15);
            let bytes = tape::encode(&t.rows[..cut]);
            assert!(common.get_or_insert_with(|| bytes.clone()) == &bytes);
            let prefix = counter(&t, 0);
            assert_eq!(prefix.len(), 1 + usize::from(first));
            let bob = *tickets(&prefix).last().unwrap();
            assert_eq!(bob, prefix.len());
            if first {
                assert_eq!(prefix[&Slot(0)], ask("Ada", 1));
            }
            let five = Life::read(&t, 5, 1, true);
            assert!(five.saves.is_empty());
            let ps = promises(&five.inputs, [3, 5]);
            assert_eq!(ps.len(), 3);
            let carried: Vec<_> = prefix
                .iter()
                .map(|(slot, value)| json!({"slot":slot, "ballot":[3,0], "value":value}))
                .collect();
            for (_, _, report) in ps {
                assert_eq!(report, &json!(carried));
            }
            let life = serde_json::to_vec(&five).unwrap();
            assert!(lives.entry((first, name)).or_insert_with(|| life.clone()) == &life);

            let log = counter(&t, 5);
            for id in 1..=3 {
                assert_eq!(counter(&t, id), log);
            }
            let answers = tickets(&log);
            println!("{film}: Bob {bob} at Zero, Five reads {answers:?}");
            if orders.is_empty() {
                assert!(log.is_empty());
                continue;
            }
            let expected = prefix
                .values()
                .cloned()
                .chain(orders.iter().map(|&n| ask("Ada", n)));
            assert!(log.values().cloned().eq(expected));
            let retry = if first { 1 } else { 1 + orders.len() };
            assert_eq!(answers.last(), Some(&retry));
            assert_eq!(&answers[..prefix.len()], tickets(&prefix));
            if orders.len() == 2 {
                assert_eq!(answers[prefix.len()], prefix.len() + 1);
            }
        }
    }
    assert_eq!(lives.len(), 6);
    Ok(())
}
