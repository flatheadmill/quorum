//! Can two endpoints positively rule out simultaneous latest votes?
use super::*;

fn run(ask: u64, answer: u64, old: u64) -> Result<Tape> {
    let mut s = campaign(10, ask, answer, old, 29)?;
    // Let One promise [3,0] at 21 but not save the new vote until 25.
    s.partition(NodeId(0), NodeId(1), 4)?;
    assert!(s.run(29)?);
    finalize(s)
}

fn campaign(period: u64, ask: u64, answer: u64, old: u64, replies: u64) -> Result<Simulator> {
    let mut h = replacement_paxos::header("paxos-volatile-ready")?;
    h.scenario = "no-overlap".into();
    h.world.tick_interval = period;
    // A real, losing proposer as well as an acceptor. Zero's Prepare
    // gets there first. Nobody promises [1,3].
    for spec in &mut h.nodes {
        spec.config["proposers"] = json!([0, 3, 4, 5]);
        if spec.node == NodeId(3) {
            spec.config["active_proposer"] = json!(3);
            spec.config["initial_round"] = json!(1);
        }
    }
    let mut s = Simulator::new(h, Box::new(io::sink()), scenarios::factory)?;
    let [zero, one, two, three, four, five] = [0, 1, 2, 3, 4, 5].map(NodeId);
    s.spawn_all()?;
    s.crash(four)?;
    s.crash(five)?;
    s.partition(three, one, ask)?;
    s.partition(one, three, answer)?;
    let start = period + 2;
    assert!(s.run(start)?);
    s.partition(zero, two, 2)?;
    s.partition(zero, three, old - start)?;
    s.partition(three, zero, replies - start)?;
    s.arm_crash(zero, s.next_input_id(), 3)?;
    s.client_message(zero, propose(json!(OLD)))?;
    s.arm_crash(one, s.next_input_id(), 1)?;
    assert!(s.run(start + 1)?);
    s.arm_crash(two, s.next_input_id(), 0)?;
    assert!(s.run(start + 3)?);
    s.recover(zero)?;
    assert!(s.run(start + 4)?);
    s.client_message(zero, propose(json!(NEW)))?;
    s.recover(one)?;
    s.recover(two)?;
    assert!(s.run(period * 2 + 1)?);
    Ok(s)
}

// Give One the first new vote, yet give Two the first reply at Zero.
// The two behind the Nack never overlap, even if Three completes the
// old majority before Two casts a new vote.
fn race(period: u64, hold_two: bool) -> Result<Tape> {
    let base = 2 * period;
    let end = 3 * period - 1;
    let mut s = campaign(period, base + 4, base + 5, base + 6, end)?;
    assert!(s.run(base + 2)?); // both Promises through
    // One's reply, Zero's loopback Chosen, Three's reply on the last
    // three steps before the next Tick.
    s.partition(NodeId(1), NodeId(0), period - 5)?;
    if hold_two {
        s.partition(NodeId(0), NodeId(2), 4)?;
    }
    assert!(s.run(end)?);
    finalize(s)
}

#[test]
fn one_more_step() -> Result<()> {
    let out = env::var_os("STEP_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    let mut lanes = None;
    for (name, t) in [
        ("original", run(26, 27, 28)?),
        ("ten", race(10, false)?),
        ("eleven", race(11, false)?),
        ("hold", race(11, true)?),
    ] {
        write(dir, &format!("{name}.jsonl"), &tape::encode(&t.rows));
        let [old, new, _] = order_in_world(&t);
        let commit = t
            .rows
            .iter()
            .position(|r| {
                r.what == "result"
                    && r.why == "commit"
                    && r.fields["node"] == 0
                    && r.fields["slot"] == 1
                    && r.fields["outcome"] == "fulfilled"
            })
            .unwrap()
            + 1;
        println!("{name}: [2,0] {old}, [3,0] {new}, Commit 1 {commit}");
        assert_eq!(old < new, name == "hold");
        assert_eq!(old < commit, name != "original");
        if name == "hold" {
            // Three's old Accept and Two's new Accept reach the same
            // batch. The next four batches each carry a distinct reply.
            assert_eq!(t.rows[old - 1].when, t.rows[new - 1].when);
            let replies: Vec<_> = t
                .rows
                .iter()
                .filter(|r| {
                    r.what == "arrive" && r.fields["to"] == 0 && r.fields["message"]["slot"] == 0
                })
                .map(|r| (r.when, r.get::<i32>("from").unwrap()))
                .collect();
            assert_eq!(replies, [(29, 2), (30, 1), (31, 0), (32, 3), (32, 3)]);
        }
        assert!(together(&t).is_empty());
        let mut view = endpoints(&t, false);
        assert!(proof(&view[1], &view[3]));
        wires(&mut view);
        write(
            dir,
            &format!("{name}.json"),
            &serde_json::to_vec_pretty(&view).unwrap(),
        );
        assert!(lanes.get_or_insert_with(|| view.clone()) == &view, "{name}");
    }
    Ok(())
}

// The six-clocks binding (sender, row) is convenient for a reader of
// the complete bundle. In isolation it gives the recipient a counter
// for someone else's machine. Use a sequence on each directed link
// instead. Keep distinct, stable references to the attempt and desire.
fn wires(lanes: &mut lanes::Lanes) {
    let mut count = BTreeMap::<[usize; 3], usize>::new();
    let mut names = BTreeMap::<[usize; 2], V>::new();
    let key = |v: &V| serde_json::from_value::<[usize; 2]>(v.clone()).unwrap();
    for r in lanes.iter().flatten() {
        if r["what"] == "attempt" && r["why"] == "send" {
            let link =
                serde_json::from_value(json!([r["node"], r["from_incarnation"], r["to"]])).unwrap();
            let n = count.entry(link).or_default();
            *n += 1;
            for field in ["message_id", "desire_id"] {
                let id = json!([link, *n, field]);
                assert!(names.insert(key(&r[field]), id).is_none());
            }
        }
    }
    for r in lanes.iter_mut().flatten() {
        for field in ["desire_id", "parent_desire_id", "message_id"] {
            if let Some(id) = r.get_mut(field) {
                if let Some(name) = names.get(&key(id)) {
                    *id = name.clone();
                } else {
                    assert_eq!(field, "desire_id"); // not an attempted Send
                }
            }
        }
        if let Some(ids) = r["abandoned_desires"].as_array() {
            assert!(ids.iter().all(|v| !names.contains_key(&key(v))));
        }
    }
}

fn votes(lane: &[V]) -> [usize; 2] {
    let mut rows = vec![];
    for (i, r) in lane.iter().enumerate() {
        let record = &r["record"];
        if r["what"] == "result"
            && r["why"] == "save"
            && r["outcome"] == "fulfilled"
            && record["record"] == "accepted"
            && record["slot"] == 0
        {
            assert_eq!(record["ballot"], json!([2 + rows.len(), 0]));
            assert_eq!(record["value"], OLD);
            rows.push(i + 1);
        }
    }
    rows.try_into().unwrap()
}

// No world coordinates, other lanes, or temporal inference from
// promised_ballot. Only the place of each end of this wire matters.
fn proof(one: &[V], three: &[V]) -> bool {
    let [old, replace] = votes(one);
    let [cast, again] = votes(three);
    let nack = json!({"type":"nack","promised_ballot":[3,0],"rejected_ballot":[1,3]});
    let position = |lane: &[V], what: &str| {
        let mut hits = lane
            .iter()
            .enumerate()
            .filter(|(_, r)| r["what"] == what && r["message"] == nack);
        let index = hits.next().unwrap().0;
        assert!(hits.next().is_none());
        index + 1
    };
    let out = position(one, "attempt");
    let back = position(three, "arrive");
    let send = &one[out - 1];
    let receive = &three[back - 1];
    assert_eq!(send["node"], 1);
    assert_eq!(receive["from"], 1);
    assert_eq!(send["to"], 3);
    assert_eq!(receive["to"], 3);
    assert_eq!(send["from_incarnation"], receive["from_incarnation"]);
    assert_eq!(send["message_id"], receive["message_id"]);
    assert_eq!(send["desire_id"], receive["parent_desire_id"]);
    println!(
        "One: old {old} → new {replace}, send {out}; Three: arrive {back}, old {cast} → new {again}"
    );
    replace < out && back < cast
}

fn ignored(t: &Tape) {
    let three = Life::read(t, 3, 0, true);
    let i = three
        .inputs
        .iter()
        .position(|i| {
            matches!(i, Input::Message { envelope: e, .. }
                if e.from == NodeId(1) && e.payload["type"] == "nack")
        })
        .unwrap();
    assert!(three.answers[i].is_empty());
    assert_eq!(three.states[i], three.states[i + 1]);
}

#[test]
fn no_overlap() -> Result<()> {
    let out = env::var_os("NACK_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    let mut matrix = BTreeMap::new();
    let mut disks = None;
    // Select a pair for each ambiguous cell and a single positive
    // witness for the chain. Not an enumeration of world schedules.
    for (ask, answer, dates) in [
        (22, 23, &[24, 28][..]),
        (22, 29, &[24, 28]),
        (26, 29, &[24, 28]),
        (26, 27, &[28]),
    ] {
        let mut twins = None;
        for &old in dates {
            let t = run(ask, answer, old)?;
            let name = format!("{ask}-{answer}-{old}");
            write(dir, &format!("{name}.jsonl"), &tape::encode(&t.rows));
            let saves = &t.projection.persistent;
            assert_eq!(disks.get_or_insert_with(|| saves.clone()), saves);
            assert!(
                !saves
                    .values()
                    .flatten()
                    .any(|r| r["record"] == "promised" && r["ballot"] == json!([1, 3]))
            );
            let mut view = endpoints(&t, false);
            assert!(twins.get_or_insert_with(|| view.clone()) == &view);
            let [first, _, _] = order_in_world(&t);
            assert_eq!(t.rows[first - 1].when, old);
            assert_eq!(together(&t).is_empty(), old == 28);
            ignored(&t);
            wires(&mut view);
            if ask == 26 && answer == 27 {
                write(
                    dir,
                    "two.json",
                    &serde_json::to_vec_pretty(&json!({"one":view[1],"three":view[3]})).unwrap(),
                );
            }
            write(
                dir,
                &format!("{name}.json"),
                &serde_json::to_vec_pretty(&view).unwrap(),
            );
            let decisive = proof(&view[1], &view[3]);
            assert_eq!(decisive, ask == 26 && answer == 27);
            if decisive {
                assert!(together(&t).is_empty());
            }
            println!(
                "{name}: proof {decisive}, overlap changes {:?}",
                together(&t)
            );
            matrix.insert((ask, answer, old), view);
        }
    }
    // The history of One gives the row only; Three gives the
    // column only. The four other lanes don't distinguish any cells.
    assert_eq!(matrix.len(), 7);
    for (&(a, b, _), x) in &matrix {
        for (&(c, d, _), y) in &matrix {
            for node in 0..6 {
                let same = match node {
                    1 => a == c,
                    3 => (b == 29) == (d == 29),
                    _ => true,
                };
                assert_eq!(x[node] == y[node], same, "{a} {b} vs {c} {d} at {node}");
            }
        }
    }
    Ok(())
}
