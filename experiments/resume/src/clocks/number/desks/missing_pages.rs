//! What did we assume when we handed the reader the order book?
use super::*;

// Three misses the first two Chosen notifications and every original
// Accept. Wake it just in time for the third Chosen. Nobody resends
// the first two. A new campaign in the second film carries all three.
fn gap(first: &str, second: &str, fill: bool) -> Result<Tape> {
    let [zero, three] = [0, 3].map(NodeId);
    let mut s = queue(1, false, first, second, None)?;
    assert!(s.run(8)?);
    s.crash(three)?;
    assert!(s.run(11)?);
    s.client_message(zero, propose(ask("Ada", 1)))?;
    assert!(s.run(13)?);
    s.recover(three)?;
    assert!(s.run(18)?);
    assert!(s.pending().is_empty());
    if fill {
        s.crash(zero)?;
        s.recover(zero)?;
        s.client_message(zero, propose(ask("Di", 1)))?;
    }
    assert!(s.run(27)?);
    let t = finalize(s)?;
    examine(&t);
    Ok(t)
}

fn again() -> Result<Tape> {
    let (mut s, leader) = through_bob(1, false)?;
    let two = NodeId(2);
    assert_eq!(s.chosen()[&two].len(), 2);
    s.crash(two)?;
    s.recover(two)?;
    s.client_message(leader, raft::propose(ask("Ada", 1)))?;
    assert!(s.run(44)?);
    s.client_message(leader, raft::propose(ask("Di", 1)))?;
    check_raft(s, leader)
}

#[derive(Default)]
struct Reader {
    slots: Vec<u64>,
    lengths: Vec<usize>,
    book: BTreeMap<Slot, V>,
    waiting: BTreeMap<Slot, V>,
}

// An observer with uninterrupted records of one node across all its
// lives. No disk, no other node, no access to the simulator's chosen map.
fn read(t: &Tape, node: i32) -> Reader {
    let mut r = Reader::default();
    for e in &t.rows {
        if e.what != "result" || e.why != "commit" || e.fields["node"] != node {
            continue;
        }
        assert_eq!(e.fields["outcome"], "fulfilled");
        let slot: Slot = e.get("slot").unwrap();
        let entry = &e.fields["entry"];
        r.slots.push(slot.0);
        if let Some(prior) = r.book.get(&slot).or_else(|| r.waiting.get(&slot)) {
            assert_eq!(entry, prior);
            assert_eq!(e.fields["classification"], "relearning");
        } else {
            assert_eq!(e.fields["classification"], "first_claim");
            r.waiting.insert(slot, entry.clone());
        }
        let mut next = Slot(r.book.len() as u64);
        while let Some(v) = r.waiting.remove(&next) {
            r.book.insert(next, v);
            next = Slot(next.0 + 1);
        }
        r.lengths.push(r.book.len());
    }
    r
}

#[test]
fn missing_pages() -> Result<()> {
    let out = env::var_os("PAGES_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    let raft = again()?;
    write(dir, "raft.jsonl", &tape::encode(&raft.rows));
    let two = read(&raft, 2);
    println!("Raft Two: {:?} → {:?}", two.slots, two.lengths);
    assert_eq!(two.slots, [0, 1, 0, 1, 2, 3]);
    assert_eq!(two.lengths, [1, 2, 2, 2, 3, 4]);
    let mut same = None;
    let mut bob_first = None;
    for (first, second, number) in [
        ("Ada", "Bob", 1),
        ("Bob", "Ada", 2),
        ("Bob", "Cy", 3),
        ("Bob", "Bob", 2),
    ] {
        let quiet = gap(first, second, false)?;
        let fill = gap(first, second, true)?;
        for (name, t) in [("quiet", &quiet), ("fill", &fill)] {
            write(
                dir,
                &format!("{first}-{second}-{name}.jsonl"),
                &tape::encode(&t.rows),
            );
        }
        let length = quiet.rows.partition_point(|r| r.when < 18);
        assert_eq!(
            tape::encode(&quiet.rows[..length]),
            tape::encode(&fill.rows[..length])
        );
        // Include even the simulator's row numbers and clock fields.
        // A drop at the closed door isn't an observation by Three.
        let lane = quiet
            .rows
            .iter()
            .filter(|r| match r.what.as_str() {
                "arrive" | "dispatch" => r.fields["to"] == 3,
                _ => r.fields.get("node") == Some(&json!(3)),
            })
            .collect::<Vec<_>>();
        let evidence = serde_json::to_vec(&(
            lane,
            Life::read(&quiet, 3, 0, true),
            Life::read(&quiet, 3, 1, true),
        ))
        .unwrap();
        assert!(same.get_or_insert_with(|| evidence.clone()) == &evidence);
        let hole = read(&quiet, 3);
        assert_eq!(hole.slots, [2]);
        assert_eq!(hole.lengths, [0]);
        assert_eq!(hole.waiting[&Slot(2)], ask("Ada", 1));
        let known = after_bob::counter(&quiet, 0);
        assert_eq!(tickets(&known)[2], number);

        let three = read(&fill, 3);
        let answers = tickets(&three.book);
        println!(
            "{first} {second} Ada: Three {:?} → {:?}, tickets {answers:?}",
            three.slots, three.lengths
        );
        assert_eq!(three.slots, [2, 0, 1, 3]);
        assert_eq!(three.lengths, [0, 1, 3, 4]);
        if first == "Bob" {
            // The Commit-only reader now knows slot 0 as well as slot 2.
            // Still the same evidence, still more than one ticket number.
            let two_claims = fill
                .rows
                .iter()
                .filter(|r| r.what == "result" && r.why == "commit" && r.fields["node"] == 3)
                .take(2)
                .collect::<Vec<_>>();
            let bytes = serde_json::to_vec(&two_claims).unwrap();
            assert!(bob_first.get_or_insert_with(|| bytes.clone()) == &bytes);
        }
        assert_eq!(answers[2], number);
        assert!(three.book.values().take(3).eq(known.values()));
        for id in 0..=3 {
            assert_eq!(read(&fill, id).book, three.book);
        }
        if first == "Ada" {
            for id in 0..=2 {
                assert_eq!(read(&raft, id).book, three.book);
            }
            assert_eq!(answers, [1, 2, 1, 3]);
        }
    }
    Ok(())
}
