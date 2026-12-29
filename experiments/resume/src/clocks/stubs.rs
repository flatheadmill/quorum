//! The disappearing stub. Who supplied a proposed value? Not who owns it.
use super::*;

// Two equal submissions actually dispatched in both films. Move a
// retirement past each. Only life 1 survives to run a campaign with
// one of those clients. Life 0 or 2 loses the other before activation.
fn forks(first: bool) -> Result<Tape> {
    let mut h = replacement_paxos::header("paxos-volatile-ready")?;
    h.scenario = "two-stubs".into();
    h.world.tick_interval = 10;
    let mut s = Simulator::new(h, Box::new(io::sink()), scenarios::factory)?;
    let [zero, three, four, five] = [0, 3, 4, 5].map(NodeId);
    s.spawn_all()?;
    s.crash(four)?;
    s.crash(five)?;
    if first {
        s.crash(zero)?;
        s.recover(zero)?;
    }
    s.client_message(zero, propose(json!(OLD)))?;
    if !first {
        s.crash(zero)?;
        s.recover(zero)?;
    }
    // Keep the third Promise off the desk in both histories.
    s.partition(three, zero, 13)?;
    assert!(s.run(11)?);
    if first {
        s.arm_crash(zero, InputId(s.next_input_id().0 + 1), 3)?;
    }
    assert!(s.run(12)?);
    if first {
        s.recover(zero)?;
    } else {
        s.arm_crash(zero, s.next_input_id(), 3)?;
    }
    s.client_message(zero, propose(json!(OLD)))?;
    if !first {
        s.recover(zero)?;
    }
    s.crash(zero)?;
    assert!(s.run(15)?);
    s.recover(zero)?;
    s.client_message(zero, propose(json!(NEW)))?;
    assert!(s.run(27)?);
    s.recover(five)?;
    s.client_message(five, propose(json!("third-customer")))?;
    assert!(s.run(37)?);
    finalize(s)
}

// These films have a single, unambiguous first allocation at slot 0
// per campaign. Follow only selected reports. Each supporting Save
// must join the same earlier offer by an actual dispatch and send,
// not just by finding another occurrence of OLD in the archive.
fn offer<'a>(report: &'a V, ballot: &V) -> &'a V {
    let mut hits = report["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|a| a["ballot"] == *ballot && a["slot"] == 0);
    let a = hits.next().unwrap();
    assert!(hits.next().is_none());
    assert_eq!(a["value"], OLD);
    assert_eq!(a["origin"]["gaps"], json!([]));
    a
}

fn trace(t: &Tape, report: &V) -> InputId {
    let mut a = offer(report, &json!([3, 5]));
    let mut route = vec![];
    while a["origin"]["kind"] == "adopted" {
        let evidence = &a["origin"]["acceptance_ancestry"];
        assert_eq!(evidence["verdict"], "established");
        assert_eq!(evidence["selection"]["verdict"], "established");
        let earlier = offer(report, &evidence["selection"]["ballot"]);
        let mut lines = vec![];
        for p in evidence["paths"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|p| p["selected"] == true)
        {
            assert_eq!(p["verdict"], "established");
            assert_eq!(p["ballot"], earlier["ballot"]);
            assert!(!p["matching_saves"].as_array().unwrap().is_empty());
            for save in p["matching_saves"].as_array().unwrap() {
                let line = save["result_line"].as_u64().unwrap() as usize;
                let r = &t.rows[line - 1];
                assert_eq!(r.what, "result");
                assert_eq!(r.why, "save");
                assert_eq!(r.fields["outcome"], "fulfilled");
                assert_eq!(
                    r.fields["record"],
                    json!({"record":"accepted","ballot":earlier["ballot"],"slot":0,"value":OLD})
                );
                assert_eq!(r.fields["node"], p["acceptor"]);
                let input: InputId = r.get("parent_input_id").unwrap();
                let Input::Message { envelope: e, .. } = &t.projection.inputs[&input] else {
                    panic!("not a vote")
                };
                assert_eq!(
                    e.payload,
                    json!({"type":"accept","ballot":earlier["ballot"],"slot":0,"value":OLD})
                );
                assert!(
                    earlier["sends"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|s| s["message_id"] == json!(e.message_id)
                            && s["desire_id"] == json!(e.parent_desire_id)
                            && s["to"] == p["acceptor"]
                            && s["close_line"] == earlier["origin"]["allocation_line"])
                );
                let allocated = earlier["origin"]["allocation_line"].as_u64().unwrap() as usize;
                let here = a["origin"]["allocation_line"].as_u64().unwrap() as usize;
                assert!(allocated < line && line < here);
                lines.push(line);
            }
        }
        assert!(!lines.is_empty());
        route.push(format!("{} via {lines:?}", a["ballot"]));
        a = earlier;
    }
    // Fresh *first* slot: take the first dispatched client in this
    // life. Dispatch can be the very turn that emits the Accept.
    assert_eq!(a["origin"]["kind"], "fresh");
    assert_eq!(
        a["origin"]["client_count"],
        json!({"allocated":1,"available":1,"certain":true})
    );
    let close = a["origin"]["allocation_line"].as_u64().unwrap() as usize;
    let at = t.rows[..close]
        .iter()
        .position(|r| {
            r.what == "dispatch"
                && r.why == "client"
                && r.fields["to"] == a["proposer"]
                && r.fields["incarnation"] == a["incarnation"]
        })
        .unwrap();
    assert_eq!(t.rows[at].fields["message"], propose(json!(OLD)));
    assert!(
        a["origin"]["support"]
            .as_array()
            .unwrap()
            .contains(&json!(at + 1))
    );
    let source = t.rows[at].get("input_id").unwrap();
    println!(
        "{} → {} fresh → line {} {source:?}",
        route.join(" → "),
        a["ballot"],
        at + 1
    );
    source
}

fn film(dir: Option<&Path>, name: &str, t: Tape, want: u64) -> (Tape, V) {
    let r = examine(&t);
    assert!(
        r["choices"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["ballot"] == json!([3, 5]) && c["slot"] == 0 && c["value"] == OLD)
    );
    write(dir, &format!("{name}.jsonl"), &tape::encode(&t.rows));
    write(
        dir,
        &format!("{name}.json"),
        &serde_json::to_vec_pretty(&r).unwrap(),
    );
    print!("{name}: ");
    assert_eq!(trace(&t, &r), InputId(want));
    (t, r)
}

// A report from Five names the preceding ballot but doesn't reach
// through it. Did the preceding desk itself remember the distinction?
fn disappears(dir: Option<&Path>) -> Result<()> {
    let mut common = None;
    for (one, two, name) in [
        (false, false, "repeat"),
        (true, false, "adopt"),
        (false, true, "other"),
        (true, true, "both"),
    ] {
        let (t, r) = film(
            dir,
            name,
            messenger::film(one, two)?,
            if one || two { 18 } else { 24 },
        );
        let desk = Life::read(&t, 0, 1, true);
        let i = desk
            .inputs
            .iter()
            .position(|v| v.input_id() == InputId(37))
            .unwrap();
        let queued = if one || two {
            json!([NEW])
        } else {
            json!([OLD, NEW])
        };
        assert_eq!(desk.states[i]["waiting"], queued);
        assert_eq!(desk.answers[i].len(), 6);
        let five = Life::read(&t, 5, 1, true);
        let last = offer(&r, &json!([3, 5]));
        assert_eq!(
            last["origin"]["acceptance_ancestry"]["selection"]["ballot"],
            json!([3, 0])
        );
        let witness = json!([
            desk.states[i + 1..],
            desk.answers[i..],
            desk.inputs[i + 1..],
            five
        ]);
        assert!(common.get_or_insert_with(|| witness.clone()) == &witness);
    }
    Ok(())
}

#[test]
fn two_stubs() -> Result<()> {
    let out = env::var_os("STUBS_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    disappears(dir)?;
    let mut common = None;
    for (first, name, want) in [(true, "first", 0), (false, "second", 10)] {
        let (t, r) = film(dir, name, forks(first)?, want);
        let desk = Life::read(&t, 0, 1, true);
        let next = Life::read(&t, 0, 3, true);
        let five = Life::read(&t, 5, 1, true);
        // Deliberately compare typed client inputs and times, NOT the
        // incarnation the host addressed. It supplies the missing join.
        let clients: Vec<_> = t
            .rows
            .iter()
            .filter(|e| e.what == "dispatch" && e.why == "client")
            .map(|e| (e.when, e.input().unwrap()))
            .collect();
        assert_eq!(clients.len(), 4);
        assert_eq!(clients[0].1.input_id(), InputId(0));
        assert_eq!(clients[1].1.input_id(), InputId(10));
        assert_eq!(desk.answers.last().unwrap().len(), 3);
        assert_eq!(
            desk.inputs.last().unwrap().input_id(),
            InputId(if first { 9 } else { 10 })
        );
        let offers = r["attempts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| {
                json!([
                    a["id"],
                    a["origin"]["kind"],
                    a["origin"]["client_count"],
                    a["origin"]["acceptance_ancestry"]
                ])
            })
            .collect::<Vec<_>>();
        let suffix = &t.rows[95..];
        assert_eq!(suffix[0].what, "crash");
        assert_eq!(suffix[0].fields["incarnation"], 2);
        let witness = json!([
            clients,
            offers,
            desk.states.last(),
            desk.answers.last(),
            next,
            five,
            t.projection.persistent,
            t.projection.chosen,
            r["choices"],
            suffix
        ]);
        assert!(common.get_or_insert_with(|| witness.clone()) == &witness);
    }
    Ok(())
}
