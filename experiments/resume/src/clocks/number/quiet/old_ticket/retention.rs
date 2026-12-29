//! What must a ticket desk remember when the old pages go away?
use super::*;

// Keep the last answer, the high-water mark, the next free number,
// even the exact set of past orders in the first pair. Ask for A1.
#[test]
fn last_answer() -> Result<()> {
    let dir = out("LAST_ANSWER_OUT");
    for raft in [false, true] {
        let algorithm = if raft { "raft" } else { "paxos" };
        let mut same = None;
        let mut suffix = None;
        for (prior, answer) in [([1, 2, 4], 1), ([2, 1, 4], 2), ([2, 3, 4], 4)] {
            let mut h = scenarios::header(if raft { "R.stale.0000" } else { "P.cold.0000" })?;
            h.scenario = "last-answer".into();
            let mut s = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory)?;
            s.spawn_all()?;
            let mut cut = 0;
            let orders = [prior[0], prior[1], prior[2], 1, 5];
            for (i, id) in orders.iter().enumerate() {
                assert!(s.run(24 + 16 * i as u64)?);
                if i == 3 {
                    cut = s.rows().len();
                    for n in [0, 1, 2] {
                        assert_eq!(s.chosen()[&NodeId(n)].len(), 3 + usize::from(raft));
                    }
                }
                let cmd = ask("Ada", *id);

                s.client_message(NodeId(0), if raft { cmd } else { propose(cmd) })?;
            }
            assert!(s.run(104)?);
            let t = close_film(s)?;
            // Every byte after the proposed checkpoint matches, not
            // just the two submissions or the entries finally chosen.
            let rest = tape::encode(&t.rows[cut..]);
            assert!(suffix.get_or_insert_with(|| rest.clone()) == &rest);
            write(
                dir.as_deref(),
                &format!("{algorithm}-{answer}.jsonl"),
                &tape::encode(&t.rows),
            );
            for n in [0, 1, 2] {
                // No recovery, holes or relearning here. Each reader has
                // only the fulfilled Commit records from its own desk.
                let log = after_bob::counter(&t, n);
                let offset = usize::from(raft);
                assert_eq!(log.len(), orders.len() + offset);
                let replies = numbers(raft, &log);
                let mut seen = std::collections::BTreeSet::new();
                for (i, id) in orders.iter().enumerate() {
                    let entry = &log[&Slot((i + offset) as u64)];
                    assert_eq!(if raft { &entry[1] } else { entry }, &ask("Ada", *id));
                    seen.insert(*id);
                    if i == 2 {
                        let compact = (
                            i + 1 + offset,
                            seen.len() + 1,
                            *seen.last().unwrap(),
                            *id,
                            replies[i],
                        );
                        assert_eq!(*same.get_or_insert(compact), compact);
                    }
                }
                assert_eq!(replies, [1, 2, 3, answer, if answer == 4 { 5 } else { 4 }]);
                if n == 0 {
                    println!("{algorithm} {prior:?} then A1 A5: {replies:?}");
                }
            }
        }
    }
    Ok(())
}

// Ada sends her order to Two first. In isolation it can wait there even
// after the other desks have agreed both to issue and to retire her ticket.
#[test]
fn forget_me() -> Result<()> {
    let dir = out("FORGET_OUT");
    let [zero, one, two] = [0, 1, 2].map(NodeId);
    for raft in [false, true] {
        let algorithm = if raft { "raft" } else { "paxos" };
        for sent in [false, true] {
            let mut h = scenarios::header(if raft { "R.stale.0000" } else { "P.cold.0000" })?;
            h.scenario = "forget-me".into();
            let mut s = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory)?;
            s.spawn_all()?;
            assert!(s.run(40)?);
            for peer in [zero, one] {
                s.partition(peer, two, 100)?;
                s.partition(two, peer, 100)?;
            }
            assert!(s.run(60)?);
            if sent {
                s.client_message(two, order(raft, "Ada"))?;
            }
            assert!(s.run(72)?);
            s.client_message(zero, order(raft, "Ada"))?;
            assert!(s.run(90)?);
            let ada = ask("Ada", 1);
            let bob = ask("Bob", 1);
            let retire = json!({"customer":"Ada","order":1,"request":"retire"});
            s.client_message(
                zero,
                if raft {
                    retire.clone()
                } else {
                    propose(retire.clone())
                },
            )?;
            assert!(s.run(130)?);
            let entry = |v: &V| if raft { json!(["cmd", v]) } else { v.clone() };
            let mut expected = vec![];
            if raft {
                expected.push(json!(["noop"]));
            }
            expected.extend([entry(&ada), entry(&retire)]);
            for n in [zero, one] {
                assert_eq!(
                    s.chosen()[&n].values().cloned().collect::<Vec<_>>(),
                    expected
                );
            }
            assert!(s.run(190)?);
            s.client_message(if raft { zero } else { two }, order(raft, "Bob"))?;
            assert!(s.run(240)?);
            let t = close_film(s)?;
            write(
                dir.as_deref(),
                &format!("{algorithm}-{sent}.jsonl"),
                &tape::encode(&t.rows),
            );
            let late = sent && !raft;
            if late {
                expected.push(entry(&ada));
            }
            expected.push(entry(&bob));
            // Two application readers of the same local claims. Both discard
            // Ada's reply. Only the second remembers that the name is spent.
            for n in 0..3 {
                let book = after_bob::counter(&t, n);
                assert_eq!(book.values().cloned().collect::<Vec<_>>(), expected);
                for remember in [false, true] {
                    let number = bobs_number(&book, raft, remember);
                    assert_eq!(number, if late && !remember { 3 } else { 2 });
                    if n == 0 {
                        println!(
                            "{algorithm} earlier copy={sent}, remember retirement={remember}: Bob {number}"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

// A ticket reader, not a change to either protocol. Retirement names an
// existing order. It returns no ticket and does not reset the dispenser.
fn bobs_number(book: &BTreeMap<Slot, V>, raft: bool, remember: bool) -> usize {
    let mut replies = BTreeMap::new();
    let mut spent = std::collections::BTreeSet::new();
    let mut issued = 0;
    for v in book.values() {
        if raft && v == &json!(["noop"]) {
            continue;
        }
        let cmd = if raft {
            assert_eq!(v[0], "cmd");
            &v[1]
        } else {
            v
        };
        let order: Order = serde_json::from_value(cmd.clone()).unwrap();
        let key = (order.customer, order.order);
        match order.request.as_str() {
            "retire" => {
                assert!(replies.remove(&key).is_some());
                if remember {
                    spent.insert(key);
                }
            }
            "take a number" => {
                if !spent.contains(&key) {
                    replies.entry(key).or_insert_with(|| {
                        issued += 1;
                        issued
                    });
                }
            }
            _ => panic!("not a ticket command"),
        }
    }
    replies[&("Bob".to_owned(), 1)]
}
