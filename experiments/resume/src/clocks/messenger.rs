//! The Chosen messenger. Can I know the two old votes never
//! overlapped without knowing if the other old vote even existed?
use super::*;

pub(super) fn film(one_saved: bool, two_saved: bool) -> Result<Tape> {
    let mut h = replacement_paxos::header("paxos-volatile-ready")?;
    h.scenario = "chosen-messenger".into();
    let mut s = Simulator::new(h, Box::new(io::sink()), scenarios::factory)?;
    let [zero, one, two, three, four, five] = [0, 1, 2, 3, 4, 5].map(NodeId);
    s.spawn_all()?;
    s.crash(four)?;
    s.crash(five)?;
    assert!(s.run(3)?);
    s.partition(zero, three, 14)?;
    s.arm_crash(zero, s.next_input_id(), 3)?;
    s.client_message(zero, propose(json!(OLD)))?;
    // Did an earlier majority overlap without Three? Give both
    // voters the same turns in every film, one armed crash at a time.
    s.partition(zero, two, 2)?;
    s.arm_crash(one, s.next_input_id(), usize::from(one_saved))?;
    assert!(s.run(4)?);
    s.arm_crash(two, s.next_input_id(), usize::from(two_saved))?;
    assert!(s.run(5)?);

    // Identical second submission at tick 5. It reaches a live chair
    // only in the film where neither One nor Two had accepted.
    let saved = one_saved || two_saved;
    if !saved {
        s.recover(zero)?;
    }
    s.client_message(zero, propose(json!(OLD)))?;
    if saved {
        s.recover(zero)?;
    }
    s.client_message(zero, propose(json!(NEW)))?;
    s.recover(one)?;
    s.recover(two)?;
    assert!(s.run(10)?);
    s.recover(five)?;
    s.client_message(five, propose(json!("third-customer")))?;
    assert!(s.run(11)?);
    s.crash(three)?;
    assert!(s.run(15)?);
    s.recover(three)?;
    assert!(s.run(20)?);
    finalize(s)
}

// Pool selected endpoint histories, INCLUDING clock fields and raw IDs.
// Keep external submissions to every node. Only the spine's global
// row number is taken out of these records.
fn bundle(t: &Tape, nodes: &[i32]) -> Vec<V> {
    t.rows
        .iter()
        .filter(|r| match r.what.as_str() {
            "external" => true,
            "dispatch" | "arrive" => nodes.contains(&r.get::<i32>("to").unwrap()),
            "spawn" | "recover" | "crash" | "desire" | "close" | "attempt" | "result" => {
                nodes.contains(&r.get::<i32>("node").unwrap())
            }
            "advance" | "header" | "finalize" | "drop" | "partition" | "arm_crash" => false,
            other => panic!("unassigned row {other}"),
        })
        .map(|r| {
            let mut v = json!(r);
            v.as_object_mut().unwrap().remove("seq");
            v
        })
        .collect()
}

// Check the premises for the local argument. Chosen is the first
// input after reconstruction, with no prior votes on this disk.
fn witness(t: &Tape, name: &str) -> usize {
    let voter = Life::read(t, 3, 1, true);
    assert_eq!(
        voter.saves,
        [json!({"record":"promised","ballot":[2,0],"from_slot":0})]
    );
    let Input::Message { envelope, .. } = &voter.inputs[0] else {
        panic!("expected Chosen")
    };
    assert_eq!(envelope.from, NodeId(5));
    assert_eq!(
        envelope.payload,
        json!({"type":"chosen","ballot":[3,5],"slot":0,"value":OLD})
    );
    let first = |why: &str| {
        t.rows
            .iter()
            .position(|e| {
                e.what == "result"
                    && e.why == why
                    && e.fields["node"] == 3
                    && e.fields["outcome"] == "fulfilled"
                    && match why {
                        "commit" => e.fields["slot"] == 0 && e.fields["entry"] == OLD,
                        "save" => {
                            e.fields["record"]
                                == json!({"record":"accepted","ballot":[2,0],"slot":0,"value":OLD})
                        }
                        _ => false,
                    }
            })
            .unwrap()
            + 1
    };
    let learned = first("commit");
    let cast = first("save");
    assert_eq!(
        t.rows[learned - 1]
            .get::<InputId>("parent_input_id")
            .unwrap(),
        voter.inputs[0].input_id()
    );
    assert!(learned < cast);
    println!("{name}: Three commits at {learned}, votes at {cast}");
    cast
}

#[test]
fn messenger() -> Result<()> {
    let out = env::var_os("MESSENGER_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    let mut groups = BTreeMap::new();
    for (one, two, name) in [
        (false, false, "repeat"),
        (true, false, "adopt"),
        (false, true, "other"),
        (true, true, "both"),
    ] {
        let t = film(one, two)?;
        let saved = one || two;
        write(dir, &format!("{name}.jsonl"), &tape::encode(&t.rows));
        let report = examine(&t);
        let cast = witness(&t, name);
        let choices = report["choices"].as_array().unwrap();
        let certificate = |ballot: [i32; 2]| {
            choices
                .iter()
                .find(|c| c["slot"] == 0 && c["value"] == OLD && c["ballot"] == json!(ballot))
        };
        let old = certificate([2, 0]).map(|c| c["first_quorum_line"].as_u64().unwrap() as usize);
        let overlap = together(&t);
        if one && two {
            let [start, stop] = overlap[..] else {
                panic!("expected earlier overlap")
            };
            assert_eq!(old, Some(start));
            assert!(stop < cast);
        } else {
            assert_eq!(old, saved.then_some(cast));
            assert!(overlap.is_empty());
        }
        println!("{name}: [2,0] first quorum {old:?}, overlap changes {overlap:?}");
        let voters: BTreeSet<_> = certificate([3, 5]).unwrap()["first_support"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["acceptor"].as_i64().unwrap())
            .collect();
        assert_eq!(voters, BTreeSet::from([1, 2]));
        for (id, did_save) in [(1, one), (2, two)] {
            let life = Life::read(&t, id, 1, true);
            assert_eq!(life.saves.len(), 1 + usize::from(did_save));
        }
        assert_eq!(
            t.rows.iter().any(|r| r.what == "drop" && r.why == "client"),
            saved
        );
        // Every node but Zero, in three pools. If one voter is
        // added to the observers, the only extra bit is its own vote.
        for (nodes, bit) in [
            (&[3, 4, 5][..], false),
            (&[1, 3, 4, 5], one),
            (&[2, 3, 4, 5], two),
        ] {
            let lives = nodes
                .iter()
                .flat_map(|&id| {
                    (0..=t.projection.incarnations[&NodeId(id)].0).map(move |inc| (id, inc))
                })
                .map(|(id, inc)| Life::read(&t, id, inc, true))
                .collect::<Vec<_>>();
            let raw = (bundle(&t, nodes), serde_json::to_vec(&lives).unwrap());
            let group = groups.entry((nodes, bit)).or_insert_with(|| raw.clone());
            assert!(*group == raw, "unexpected disclosure: {name}, {nodes:?}");
        }
    }
    assert_eq!(groups.len(), 5);
    Ok(())
}
