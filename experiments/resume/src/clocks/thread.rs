//! Does *where* we record a fruitless turn matter even if we keep its contents?
use super::*;

fn run(outward: u64, back: u64) -> Result<Tape> {
    let mut s = deal("12RC", Some((outward, back)), 4)?;
    s.recover(NodeId(1))?;
    s.recover(NodeId(2))?;
    assert!(s.run(22)?);
    // Let the first two Promises through. Hold the later replies so
    // Three's slow road won't also reorder the new acknowledgments.
    for n in [1, 2] {
        s.partition(NodeId(n), NodeId(0), 4)?;
    }
    finish(s, 1..=3)
}

// File one complete arrival in the margin, preserving its contents but
// forgetting where it belonged. Name by local position AFTER filing.
// This is a comparison of views, never a replacement tape or a replay.
fn margin(t: &Tape) -> lanes::Lanes {
    let mut letters = t.rows.iter().enumerate().filter(|(_, r)| {
        r.what == "arrive"
            && r.fields["from"] == 3
            && r.fields["to"] == 0
            && r.fields["message"] == json!({"type":"accepted","ballot":[2,0],"slot":0,"value":OLD})
    });
    let (at, arrival) = letters.next().unwrap();
    assert!(letters.next().is_none());
    let (left, rest) = t.rows.split_at(at);
    let (turn, right) = rest.split_at(3);
    let dispatch = &turn[1];
    let close = &turn[2];
    assert_eq!(dispatch.what, "dispatch");
    assert_eq!(dispatch.fields["message_id"], arrival.fields["message_id"]);
    assert_eq!(close.what, "close");
    assert_eq!(close.fields["input_id"], dispatch.fields["input_id"]);
    assert_eq!(close.fields["count"], 0);
    let chair = Life::read(t, 0, 1, true);
    let i = chair
        .inputs
        .iter()
        .position(|input| json!(input.input_id()) == dispatch.fields["input_id"])
        .unwrap();
    assert!(chair.answers[i].is_empty());
    assert_eq!(chair.states[i], chair.states[i + 1]);
    lanes::project(left.iter().chain(right).chain(turn), false)
}

#[test]
fn thread() -> Result<()> {
    let out = env::var_os("THREAD_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    let mut full = vec![];
    let mut filed = vec![];
    for (name, there, back) in [("early", 21, 22), ("later", 21, 23), ("apart", 24, 22)] {
        let t = run(there, back)?;
        let view = endpoints(&t, false);
        let overlap = together(&t);
        let [old, carried, _] = order_in_world(&t);
        assert_eq!(overlap.is_empty(), name == "apart");
        assert_eq!(old < carried, name != "apart");
        let downstream = bracket(
            &view,
            if name == "early" { 1 } else { 3 },
            if name == "early" {
                "promise"
            } else {
                "accepted"
            },
        );
        if name == "early" {
            assert_eq!(downstream, [1, 2, 3]);
            finger(&view);
        } else {
            assert_eq!(downstream, [3]);
        }
        println!("{name}: overlap boundaries {overlap:?}");
        write(dir, &format!("{name}.jsonl"), &tape::encode(&t.rows));
        full.push(view);
        filed.push(margin(&t));
    }
    assert!(full[0] != full[1]);
    assert!(full[1] == full[2]);
    assert!(filed[0] == filed[1] && filed[1] == filed[2]);
    Ok(())
}

// Coordinates for reading the two crossing paths by hand. The endpoints
// at either end of a wire print the same message_id (sender, local row).
fn finger(view: &lanes::Lanes) {
    for node in [1, 3, 0] {
        for (index, r) in view[node].iter().enumerate() {
            let m = &r["message"];
            let wire = match m["type"].as_str() {
                Some("promise") => {
                    m["ballot"] == json!([3, 0]) && (r["from"] == 1 || r["node"] == 1)
                }
                Some("accepted") => {
                    m["ballot"] == json!([2, 0]) && (r["from"] == 3 || r["node"] == 3)
                }
                Some("accept") => {
                    m["ballot"] == json!([3, 0]) && m["slot"] == 0 && (r["to"] == 1 || r["to"] == 3)
                }
                _ => false,
            };
            let at = index + 1;
            if wire && (r["what"] == "arrive" || r["what"] == "attempt") {
                println!(
                    "{node}:{at} {} {} {}",
                    r["what"], m["type"], r["message_id"]
                );
            }
            if r["what"] == "result"
                && r["outcome"] == "fulfilled"
                && r["record"]["record"] == "accepted"
                && r["record"]["slot"] == 0
            {
                println!("{node}:{at} saved {}", r["record"]["ballot"]);
            }
        }
    }
}
