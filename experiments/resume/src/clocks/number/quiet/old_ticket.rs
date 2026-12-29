//! The desk that knows Ada's number but not how many tickets there are.
use super::*;

fn island(raft: bool, second: &str) -> Result<Tape> {
    let mut h = scenarios::header(if raft { "R.stale.0000" } else { "P.cold.0000" })?;
    h.scenario = "old-ticket".into();
    let mut s = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory)?;
    s.spawn_all()?;
    assert!(s.run(24)?);
    s.client_message(NodeId(0), order(raft, "Ada"))?;
    assert!(s.run(40)?);
    for peer in [NodeId(0), NodeId(1)] {
        s.partition(peer, NodeId(2), 100)?;
        s.partition(NodeId(2), peer, 100)?;
    }
    s.client_message(NodeId(0), order(raft, second))?;
    assert!(s.run(56)?);
    s.client_message(NodeId(0), order(raft, "Cy"))?;
    assert!(s.run(72)?);
    close_film(s)
}

#[test]
fn old_ticket() -> Result<()> {
    for raft in [false, true] {
        let retry = island(raft, "Ada")?;
        let fresh = island(raft, "Bob")?;
        let a = desk(&retry);
        let b = desk(&fresh);
        for (x, y) in a.iter().zip(&b) {
            assert_eq!(x, y);
        }
        assert_eq!(a.len(), b.len());
        for (t, second) in [(&retry, "Ada"), (&fresh, "Bob")] {
            for node in 0..3 {
                let mut orders = vec![ask("Ada", 1)];
                if node != 2 {
                    orders.push(ask(second, 1));
                    orders.push(ask("Cy", 1));
                }
                let log = after_bob::counter(t, node);
                let expected = if raft {
                    let mut values = vec![json!(["noop"])];
                    values.extend(orders.iter().map(|v| json!(["cmd", v])));
                    values
                } else {
                    orders.clone()
                };
                assert_eq!(log.into_values().collect::<Vec<_>>(), expected);
                let commands = orders
                    .into_iter()
                    .enumerate()
                    .map(|(i, v)| (Slot(i as u64), v))
                    .collect();
                let answers = tickets(&commands);
                let expected = match (node, second) {
                    (2, _) => vec![1],
                    (_, "Ada") => vec![1, 1, 2],
                    _ => vec![1, 2, 3],
                };
                assert_eq!(answers, expected);
                println!("raft={raft} {second} desk {node}: {answers:?}");
            }
        }
    }
    Ok(())
}

fn out(key: &str) -> Option<std::path::PathBuf> {
    let dir = env::var_os(key).map(std::path::PathBuf::from);
    if let Some(d) = &dir {
        fs::create_dir(d).unwrap();
    }
    dir
}

// Keep customer names, timing and even the number of distinct orders fixed.
// Move Bob's retry around Cy. Then let Cy ask about a different order.
fn through_knocks(raft: bool, b: u64, c: u64) -> Result<Simulator> {
    let mut h = scenarios::header(if raft { "R.stale.0000" } else { "P.cold.0000" })?;
    h.scenario = "two-bobs".into();
    let mut s = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory)?;
    let [zero, one, two] = [0, 1, 2].map(NodeId);
    let msg = |v: V| if raft { v } else { propose(v) };
    s.spawn_all()?;
    assert!(s.run(24)?);
    s.client_message(zero, order(raft, "Ada"))?;
    assert!(s.run(40)?);
    for peer in [zero, one] {
        s.partition(peer, two, 100)?;
        s.partition(two, peer, 100)?;
    }
    for (at, name, id) in [
        (40, "Bob", 1),
        (56, "Bob", b),
        (72, "Cy", c),
        (88, "Bob", 3 - b),
        (104, "Di", 1),
    ] {
        assert!(s.run(at)?);
        s.client_message(zero, msg(ask(name, id)))?;
        if at == 56 {
            assert!(s.run(60)?);
            s.client_message(two, order(raft, "Cy"))?;
        }
    }
    assert!(s.run(120)?);
    for customer in ["Ada", "Cy"] {
        s.client_message(two, order(raft, customer))?;
    }
    assert!(s.run(130)?);
    Ok(s)
}

fn bobs(raft: bool, b: u64, c: u64, bounce: bool) -> Result<(Tape, usize)> {
    let mut s = through_knocks(raft, b, c)?;
    let two = NodeId(2);
    let stop = s.rows().len();
    if bounce {
        s.crash(two)?;
        s.recover(two)?;
    }
    assert!(s.run(240)?);
    Ok((close_film(s)?, stop))
}

// Compare an uninterrupted reader's book, never the process's private memory.
fn numbers(raft: bool, log: &BTreeMap<Slot, V>) -> Vec<usize> {
    let mut commands = BTreeMap::new();
    for (i, (slot, v)) in log.iter().enumerate() {
        assert_eq!(slot.0, i as u64);
        if raft && v == &json!(["noop"]) {
            continue;
        }
        let value = if raft {
            assert_eq!(v[0], "cmd");
            v[1].clone()
        } else {
            v.clone()
        };
        commands.insert(Slot(commands.len() as u64), value);
    }
    tickets(&commands)
}

#[test]
fn two_bobs() -> Result<()> {
    let out = out("TWO_BOBS_OUT");
    let dir = out.as_deref();
    for raft in [false, true] {
        let mut seen: Option<Vec<V>> = None;
        for (name, b, c, nums) in [
            ("late", 1, 1, [1usize, 2, 2, 3, 4, 5]),
            ("early", 2, 1, [1, 2, 3, 4, 2, 5]),
            ("other", 1, 2, [1, 2, 2, 3, 4, 5]),
        ] {
            let mut prefix = None;
            for bounce in [false, true] {
                let (t, stop) = bobs(raft, b, c, bounce)?;
                let f = format!(
                    "{}-{name}-{}.jsonl",
                    if raft { "raft" } else { "paxos" },
                    if bounce { "restart" } else { "live" }
                );
                write(dir, &f, &tape::encode(&t.rows));
                let before = &t.rows[..stop];
                let enc = tape::encode(before);
                assert_eq!(prefix.get_or_insert_with(|| enc.clone()), &enc);
                let view: Vec<_> = desk(&t)
                    .into_iter()
                    .filter(|e| e["seq"].as_u64().unwrap() < stop as u64)
                    .collect();
                let first = seen.get_or_insert_with(|| view.clone());
                for (x, y) in first.iter().zip(&view) {
                    assert_eq!(x, y);
                }
                assert_eq!(first.len(), view.len());
                let clients: Vec<_> = view
                    .windows(2)
                    .filter(|w| w[0]["what"] == "dispatch" && w[0]["why"] == "client")
                    .collect();
                assert_eq!(clients.len(), 3);
                for (turn, who) in clients.iter().zip(["Cy", "Ada", "Cy"]) {
                    assert_eq!(turn[0]["message"], order(raft, who));
                    assert_eq!(turn[1]["what"], "close");
                    assert_eq!(turn[1]["count"], 0);
                }
                let pre = quorum::projection::Projection::from_rows(before)?;
                let ordered = [
                    ask("Ada", 1),
                    ask("Bob", 1),
                    ask("Bob", b),
                    ask("Cy", c),
                    ask("Bob", 3 - b),
                    ask("Di", 1),
                ];
                for n in [NodeId(0), NodeId(1)] {
                    for (i, cmd) in ordered.iter().enumerate() {
                        let entry = &pre.chosen[&n][&Slot(i as u64 + u64::from(raft))];
                        assert_eq!(if raft { &entry[1] } else { entry }, cmd);
                    }
                }
                let mut expected = nums.to_vec();
                if !raft && !bounce {
                    let cy = if c == 1 { nums[3] } else { 6 };
                    expected.extend([cy, 1, cy]);
                }
                for n in [NodeId(0), NodeId(1), NodeId(2)] {
                    let old = if n == NodeId(2) {
                        &nums[..1]
                    } else {
                        &nums[..]
                    };
                    assert_eq!(numbers(raft, &pre.chosen[&n]), old);
                    let final_log = &t.projection.chosen[&n];
                    assert_eq!(numbers(raft, final_log), expected);
                    if !raft && !bounce {
                        for (slot, who) in [(6, "Cy"), (7, "Ada"), (8, "Cy")] {
                            assert_eq!(final_log[&Slot(slot)], ask(who, 1));
                        }
                    }
                }
                println!(
                    "{f}: {} Two rows through 130; majority {nums:?}, all at 240 {expected:?}",
                    view.len()
                );
            }
        }
    }
    Ok(())
}

fn missing_second(missing: &str, visible: &[&str]) -> Result<Simulator> {
    let mut h = scenarios::header("P.cold.0000")?;
    h.scenario = "who-was-first".into();
    let mut s = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory)?;
    let [zero, two] = [0, 2].map(NodeId);
    s.spawn_all()?;
    assert!(s.run(24)?);
    s.client_message(zero, order(false, "Ada"))?;
    assert!(s.run(40)?);
    s.crash(two)?;
    s.client_message(zero, order(false, missing))?;
    assert!(s.run(52)?);
    s.recover(two)?;
    assert!(s.run(56)?);

    for (i, name) in visible.iter().enumerate() {
        s.client_message(zero, order(false, name))?;
        assert!(s.run(72 + 16 * i as u64)?);
    }
    Ok(s)
}

#[test]
fn cy_gap() -> Result<()> {
    let out = out("GAPS_OUT");
    let dir = out.as_deref();
    let mut seen: Option<Vec<V>> = None;
    for (missing, expected) in [("Cy", 2), ("Bob", 3), ("Di", 4)] {
        let mut s = missing_second(missing, &["Bob", "Cy"])?;
        let [zero, one, two] = [0, 1, 2].map(NodeId);
        let pages = s.chosen()[&two].clone();
        assert_eq!(
            pages,
            [
                (Slot(0), ask("Ada", 1)),
                (Slot(2), ask("Bob", 1)),
                (Slot(3), ask("Cy", 1))
            ]
            .into()
        );
        let book = s.chosen()[&one].clone();
        assert_eq!(tickets(&book)[3], expected);
        s.crash(zero)?;
        assert!(s.run(150)?);
        let t = close_film(s)?;
        write(dir, &format!("{missing}.jsonl"), &tape::encode(&t.rows));
        // The first hint isn't a claim. Keep the two landmarks separate.
        let endpoint = desk(&t);
        let at = |line: u64| endpoint.iter().find(|r| r["seq"] == line - 1).unwrap();
        for (line, slot, name) in [(807, 3, "Cy"), (1201, 1, missing)] {
            let claim = at(line);
            assert_eq!(claim["what"], "result");
            assert_eq!(claim["why"], "commit");
            assert_eq!(claim["outcome"], "fulfilled");
            assert_eq!(claim["slot"], slot);
            assert_eq!(claim["entry"], ask(name, 1));
        }
        let hint = at(1073);
        assert_eq!(hint["what"], "arrive");
        assert_eq!(hint["message"]["type"], "accept");
        assert_eq!(hint["message"]["slot"], 1);
        assert_eq!(hint["message"]["value"], ask(missing, 1));
        let view: Vec<_> = endpoint
            .into_iter()
            .take_while(|e| e["seq"].as_u64().unwrap() < 1072)
            .collect();
        let first = seen.get_or_insert_with(|| view.clone());
        assert_eq!(first.len(), view.len());
        for (a, b) in first.iter().zip(&view) {
            assert_eq!(a, b);
        }
        let after = &t.projection.chosen[&two];
        assert_eq!(after, &book);
        println!(
            "{missing}: Two across both lives, {} endpoint rows before line 1073, commands 0:A _ 2:B 3:C; with repair {:?}",
            view.len(),
            tickets(after)
        );
    }
    Ok(())
}

#[test]
fn old_zero() -> Result<()> {
    let out = out("OLD_ZERO_OUT");
    let dir = out.as_deref();
    for raft in [false, true] {
        let mut seen: Option<Vec<V>> = None;
        for next in ["Ada", "Bob"] {
            let mut h = scenarios::header(if raft { "R.stale.0000" } else { "P.cold.0000" })?;
            h.scenario = "old-zero".into();
            let mut s = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory)?;
            let [zero, one, two] = [0, 1, 2].map(NodeId);
            s.spawn_all()?;
            assert!(s.run(24)?);
            s.client_message(zero, order(raft, "Ada"))?;
            assert!(s.run(40)?);
            for peer in [one, two] {
                s.partition(peer, zero, 100)?;
                s.partition(zero, peer, 100)?;
            }
            assert!(s.run(60)?);
            s.client_message(zero, order(raft, "Cy"))?;
            assert!(s.run(100)?);
            s.client_message(one, order(raft, next))?;
            assert!(s.run(130)?);
            let stop = s.rows().len();
            let expected = if next == "Ada" { [1, 1] } else { [1, 2] };
            assert_eq!(numbers(raft, &s.chosen()[&zero]), [1]);
            for n in [one, two] {
                assert_eq!(numbers(raft, &s.chosen()[&n]), expected);
            }
            assert!(s.run(240)?);
            let t = close_film(s)?;
            let f = format!("{}-{next}.jsonl", if raft { "raft" } else { "paxos" });
            write(dir, &f, &tape::encode(&t.rows));
            let view: Vec<_> = desks(&t, &[0])
                .into_iter()
                .filter(|e| e["seq"].as_u64().unwrap() < stop as u64)
                .collect();
            let first = seen.get_or_insert_with(|| view.clone());
            for (a, b) in first.iter().zip(&view) {
                assert_eq!(a, b);
            }
            assert_eq!(first.len(), view.len());
            for n in [zero, one, two] {
                assert_eq!(numbers(raft, &t.projection.chosen[&n]), expected);
            }
            let saves: Vec<_> = t
                .rows
                .iter()
                .filter(|r| {
                    r.what == "result"
                        && r.why == "save"
                        && r.fields["node"] == 0
                        && r.fields["outcome"] == "fulfilled"
                })
                .collect();
            let finds = |predicate: &dyn Fn(&V) -> bool| {
                saves
                    .iter()
                    .find(|r| predicate(&r.fields["record"]))
                    .unwrap()
                    .seq
                    + 1
            };
            let (disk, lost) = if raft {
                (
                    finds(&|v| v["entry"] == json!(["cmd", ask("Cy", 1)])),
                    finds(&|v| v["record"] == "log_truncate" && v["len"] == 2),
                )
            } else {
                (
                    finds(&|v| v["value"] == ask("Cy", 1)),
                    finds(&|v| {
                        v["value"] == ask(next, 1) && v["slot"] == 1 && v["ballot"] == json!([1, 1])
                    }),
                )
            };
            assert!(disk < lost);
            println!(
                "{f}: Zero {} rows through 130, Cy saved {disk}, displaced {lost}, all at 240 {expected:?}",
                view.len()
            );
        }
    }
    Ok(())
}

#[test]
fn one_letter() -> Result<()> {
    let dir = out("LETTER_CUT_OUT");
    // Input 201: two heartbeats, six old slots to all three desks,
    // then Cy's first order to Zero, One and finally Two itself.
    let mut chair = None;
    for sent in 0..=2 {
        let mut prefix = None;
        for absent in [0, 1] {
            let mut s = through_knocks(false, 1, 2)?;
            let two = NodeId(2);
            s.arm_crash(two, quorum::InputId(201), 20 + sent)?;
            assert!(s.run(142)?);
            assert!(s.live_incarnation(two).is_none());
            let bytes = tape::encode(s.rows());
            assert_eq!(prefix.get_or_insert_with(|| bytes.clone()), &bytes);
            let voters: Vec<_> = s
                .rows()
                .iter()
                .filter(|e| {
                    e.what == "result"
                        && e.why == "save"
                        && e.fields["outcome"] == "fulfilled"
                        && e.fields["record"]["record"] == "accepted"
                        && e.fields["record"]["slot"] == 6
                })
                .map(|e| {
                    assert_eq!(e.fields["record"]["value"], ask("Cy", 1));
                    assert_eq!(e.fields["record"]["ballot"], json!([1, 2]));
                    e.fields["node"].as_u64().unwrap() as usize
                })
                .collect();
            assert_eq!(voters, (0..sent).collect::<Vec<_>>());
            assert!(s.chosen().values().all(|b| !b.contains_key(&Slot(6))));

            let peer = NodeId(1 - absent);
            s.crash(NodeId(absent))?;
            s.recover(two)?;
            assert!(s.run(210)?);
            // No further customer until the survivors have campaigned.
            let kept = voters.contains(&(peer.0 as usize));
            let cy = ask("Cy", 1);
            assert_eq!(s.chosen()[&two].get(&Slot(6)), kept.then_some(&cy));
            s.client_message(peer, order(false, "Eve"))?;
            assert!(s.run(280)?);
            let t = close_film(s)?;
            write(
                dir.as_deref(),
                &format!("sent-{sent}-without-{absent}.jsonl"),
                &tape::encode(&t.rows),
            );
            if sent == 1 {
                // The old reply catches up with a different life of Two.
                let view: Vec<_> = desk(&t)
                    .into_iter()
                    .take_while(|r| r["seq"].as_u64().unwrap() < 1884)
                    .collect();
                assert_eq!(view.len(), 469);
                let claims: Vec<_> = view
                    .iter()
                    .filter(|r| {
                        r["what"] == "result" && r["why"] == "commit" && r["outcome"] == "fulfilled"
                    })
                    .collect();
                assert_eq!(claims.len(), 6);
                let mut prefix = BTreeMap::new();
                for (i, r) in claims.iter().enumerate() {
                    assert_eq!(r["incarnation"], 0);
                    assert_eq!(r["slot"], i);
                    prefix.insert(Slot(i as u64), r["entry"].clone());
                }
                let answers = tickets(&prefix);
                let lookup = |order| {
                    prefix
                        .values()
                        .zip(&answers)
                        .find(|(v, _)| **v == ask("Cy", order))
                        .map(|(_, n)| *n)
                };
                assert_eq!(lookup(2), Some(3));
                assert_eq!(lookup(1), None);

                assert!(chair.get_or_insert_with(|| view.clone()) == &view);
                let replies: Vec<_> = view
                    .iter()
                    .filter(|r| {
                        r["what"] == "dispatch"
                            && r["incarnation"] == 1
                            && r["message"]["type"] == "accepted"
                    })
                    .collect();
                assert_eq!(replies.len(), 13);
                for (i, r) in replies.iter().enumerate() {
                    assert_eq!(r["from"], i % 2);
                    assert_eq!(r["message"]["slot"], i / 2);
                    assert_eq!(r["message"]["ballot"], json!([1, 2]));
                }
                assert_eq!(replies[12]["seq"], 1882);
                assert_eq!(replies[12]["message"]["value"], cy);
                let close = view.last().unwrap();
                assert_eq!(close["what"], "close");
                assert_eq!(close["count"], 0);
                // What reaches the new proposer in Phase 1 is different.
                let lines = if kept { [1945, 1948] } else { [1956, 1959] };
                for (line, source) in lines.into_iter().zip([peer, two]) {
                    let r = &t.rows[line - 1];
                    assert_eq!(r.what, "dispatch");
                    assert_eq!(r.fields["to"], peer.0);
                    assert_eq!(r.fields["from"], source.0);
                    let msg = &r.fields["message"];
                    assert_eq!(msg["type"], "promise");
                    let report = msg["accepted"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|v| v["slot"] == 6);
                    assert_eq!(
                        report.map(|v| &v["value"]),
                        (source == peer && kept).then_some(&cy)
                    );
                }
            }
            for node in [two, peer] {
                let book = &t.projection.chosen[&node];
                assert_eq!(book[&Slot(if kept { 7 } else { 6 })], ask("Eve", 1));
                let answers = numbers(false, book);
                assert_eq!(&answers[6..], if kept { &[6, 7][..] } else { &[6][..] });
            }
            println!(
                "Cy votes {voters:?}, desk {absent} down: Eve gets {}",
                if kept { 7 } else { 6 }
            );
        }
    }
    Ok(())
}

// Could the two live desks tell whether carrying Cy forward was also
// preserving an already chosen order? Both letters escaped. Only Zero replied.
#[test]
fn silent_second() -> Result<()> {
    let dir = out("SILENT_OUT");
    let [zero, one, two] = [0, 1, 2].map(NodeId);
    let mut survivors: Option<Vec<V>> = None;
    let mut calls: Option<Vec<V>> = None;
    for k in [0, 1] {
        let mut past = None;
        for swap in [false, true] {
            let mut s = through_knocks(false, 1, 2)?;
            s.arm_crash(two, quorum::InputId(201), 22)?;
            assert!(s.run(141)?);
            s.arm_crash(one, quorum::InputId(220), k)?;
            assert!(s.run(142)?);
            assert!(s.live_incarnation(two).is_none() && s.live_incarnation(one).is_none());
            let bytes = tape::encode(s.rows());
            assert_eq!(past.get_or_insert_with(|| bytes.clone()), &bytes);
            let voters = s
                .rows()
                .iter()
                .filter(|r| {
                    r.what == "result" && r.why == "save" && r.fields["record"]["slot"] == 6
                })
                .map(|r| {
                    assert_eq!(r.fields["outcome"], "fulfilled");
                    assert_eq!(r.fields["record"]["ballot"], json!([1, 2]));
                    assert_eq!(r.fields["record"]["value"], ask("Cy", 1));
                    r.fields["node"].as_u64().unwrap()
                })
                .collect::<Vec<_>>();
            assert_eq!(voters, (0..=k as u64).collect::<Vec<_>>());
            let peer = if swap {
                s.crash(zero)?;
                s.recover(one)?;
                one
            } else {
                zero
            };
            s.recover(two)?;
            assert!(s.run(210)?);
            let keep = !swap || k == 1;
            assert_eq!(
                s.chosen()[&two].get(&Slot(6)),
                keep.then_some(&ask("Cy", 1))
            );
            s.client_message(peer, order(false, "Eve"))?;
            assert!(s.run(280)?);
            let t = close_film(s)?;
            let name = format!("cut-{k}-with-{}", peer.0);
            write(
                dir.as_deref(),
                &format!("{name}.jsonl"),
                &tape::encode(&t.rows),
            );
            for node in [peer, two] {
                let log = &t.projection.chosen[&node];
                assert_eq!(log[&Slot(if keep { 7 } else { 6 })], ask("Eve", 1));
                assert_eq!(
                    &numbers(false, log)[6..],
                    if keep { &[6, 7][..] } else { &[6][..] }
                );
            }
            if !swap {
                let promise = &t.rows[1955 + 2 * k];
                assert_eq!(promise.what, "dispatch");
                assert_eq!(promise.fields["to"], 0);
                assert_eq!(promise.fields["input_id"], 240);
                assert_eq!(promise.fields["message"]["type"], "promise");
                let mut both = desks(&t, &[0, 2]);
                assert_eq!(both.len(), 2286);

                for v in &mut both {
                    v.as_object_mut().unwrap().remove("seq");
                }
                assert!(survivors.get_or_insert_with(|| both.clone()) == &both);
                let all: Vec<_> = t
                    .rows
                    .iter()
                    .filter(|r| {
                        matches!(
                            r.what.as_str(),
                            "spawn"
                                | "recover"
                                | "arrive"
                                | "dispatch"
                                | "desire"
                                | "close"
                                | "external"
                        ) || r.why == "send"
                    })
                    .map(|r| {
                        let mut v = json!(r);
                        v.as_object_mut().unwrap().remove("seq");
                        v
                    })
                    .collect();
                assert!(calls.get_or_insert_with(|| all.clone()) == &all);
                println!(
                    "{} survivor rows, {} input/answer/mail rows",
                    both.len(),
                    all.len()
                );
            }
            println!(
                "{name}: old voters {voters:?}, Eve {}",
                if keep { 7 } else { 6 }
            );
        }
    }
    Ok(())
}

mod retention;

// One extra visible order breaks the illusion that possible answers form
// an interval. Give the hole every visible identity, then one fresh one.
#[test]
fn not_three() -> Result<()> {
    let dir = out("NOT_THREE_OUT");
    let mut seen = None;
    for (missing, rank) in [("Ada", 4), ("Bob", 4), ("Di", 4), ("Cy", 2), ("Eve", 5)] {
        let s = missing_second(missing, &["Bob", "Di", "Cy"])?;
        let t = close_film(s)?;
        write(
            dir.as_deref(),
            &format!("{missing}.jsonl"),
            &tape::encode(&t.rows),
        );
        let view = desk(&t);
        let first = seen.get_or_insert_with(|| view.clone());
        assert_eq!(first.len(), view.len());
        for (a, b) in first.iter().zip(&view) {
            assert_eq!(a, b);
        }
        let pages = &t.projection.chosen[&NodeId(2)];
        assert_eq!(
            pages,
            &[
                (Slot(0), ask("Ada", 1)),
                (Slot(2), ask("Bob", 1)),
                (Slot(3), ask("Di", 1)),
                (Slot(4), ask("Cy", 1))
            ]
            .into()
        );
        for n in [NodeId(0), NodeId(1)] {
            let book = &t.projection.chosen[&n];
            assert_eq!(book[&Slot(1)], ask(missing, 1));
            assert_eq!(tickets(book)[4], rank);
        }
        println!(
            "Ada _ Bob Di Cy: {} identical rows at Two, hide {missing}, Cy gets {rank}",
            view.len()
        );
    }
    Ok(())
}
