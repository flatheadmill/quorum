//! Did this machine already claim Ada before it crashed?
use super::*;

fn film(raft: bool, after: bool) -> Result<Tape> {
    let mut s = start(raft, "Ada")?;
    let at = sent(raft);
    let two = NodeId(2);
    assert!(s.run(at)?);
    s.recover(two)?;
    // Prior deliveries in this frozen batch: Chosen to Zero and One,
    // or an Append to One. Cut before/after the claim for Ada, after
    // Raft's LogAppend and no-op claim. Neither cut sends a reply.
    let (ahead, earlier) = if raft { (1, 2) } else { (2, 0) };
    s.arm_crash(
        two,
        InputId(s.next_input_id().0 + ahead),
        earlier + usize::from(after),
    )?;
    assert!(s.run(at + 1)?);
    assert!(s.live_incarnation(two).is_none());
    s.recover(two)?;
    if !raft {
        s.crash(NodeId(0))?;
    }
    assert!(s.run(140)?);
    close_film(s)
}
// Move the cut back one effect in the later film. Apart from row
// numbers this must explain the entire difference, even host timers.
fn check_cut(before: &Tape, after: &Tape, claims: &[V], raft: bool) {
    let completed = if raft { 2 } else { 0 };
    let first = &claims[0];
    let later = &claims[1];
    let id = &first["desire_id"];
    let input = &first["parent_input_id"];
    let mut expected = before.rows.iter();
    let mut skipped = vec![];
    for row in &after.rows {
        let mut r = json!(row);
        match (row.what.as_str(), row.why.as_str()) {
            ("arm_crash", _) if r["input_id"] == *input => {
                assert_eq!(r["completed_results"], completed + 1);
                r["completed_results"] = json!(completed);
            }
            ("attempt" | "result", "commit") if r["desire_id"] == *id => {
                skipped.push(row.what.as_str());
                continue;
            }
            ("crash", _) if r["cut"]["input_id"] == *input => {
                assert_eq!(r["cut"]["completed_results"], completed + 1);
                r["cut"]["completed_results"] = json!(completed);
                let rest = r["abandoned_desires"].as_array_mut().unwrap();
                assert_eq!(rest.len(), if raft { 2 } else { 0 });
                rest.insert(0, id.clone());
                if !raft {
                    // After its only effect Paxos had no open answer.
                    assert!(r["input_id"].is_null());
                    r["input_id"] = input.clone();
                }
            }
            ("result", "commit") if r["desire_id"] == later["desire_id"] => {
                r["classification"] = json!("first_claim");
            }
            _ => {}
        }
        let earlier = expected.next().unwrap();
        r["seq"] = json!(earlier.seq);
        assert_eq!(r, json!(earlier));
    }
    assert_eq!(skipped, ["attempt", "result"]);
    assert!(expected.next().is_none());
}

// Compare what went into and came out of every receive, not whether
// every requested effect made it past the cut.
fn calls(t: &Tape) -> Vec<V> {
    t.rows
        .iter()
        .filter(|r| {
            matches!(
                r.what.as_str(),
                "header"
                    | "spawn"
                    | "external"
                    | "arrive"
                    | "dispatch"
                    | "desire"
                    | "close"
                    | "recover"
            ) || r.why == "save"
                || r.why == "send"
        })
        .map(|r| {
            let mut v = json!(r);
            v.as_object_mut().unwrap().remove("seq");
            v
        })
        .collect()
}

fn receipts(t: &Tape, raft: bool) -> Vec<V> {
    let ada = if raft {
        json!(["cmd", ask("Ada", 1)])
    } else {
        ask("Ada", 1)
    };
    desk(t)
        .into_iter()
        .filter(|r| {
            r["what"] == "result"
                && r["why"] == "commit"
                && r["outcome"] == "fulfilled"
                && r["entry"] == ada
        })
        .collect()
}

#[test]
fn receipt_book() -> Result<()> {
    let out = env::var_os("BOOK_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    for raft in [false, true] {
        let algorithm = if raft { "raft" } else { "paxos" };
        let before = film(raft, false)?;
        let after = film(raft, true)?;
        for (cut, t) in [("before", &before), ("after", &after)] {
            write(
                dir,
                &format!("{algorithm}-{cut}.jsonl"),
                &tape::encode(&t.rows),
            );
        }
        assert_eq!(before.projection.persistent, after.projection.persistent);
        assert_eq!(before.projection.chosen, after.projection.chosen);
        let a = calls(&before);
        let b = calls(&after);
        for (x, y) in a.iter().zip(&b) {
            assert_eq!(x, y);
        }
        assert_eq!(a.len(), b.len());
        let a = receipts(&before, raft);
        let b = receipts(&after, raft);
        assert_eq!((a.len(), b.len()), (1, 2));
        assert_eq!(a[0]["classification"], "first_claim");
        assert_eq!(b[0]["classification"], "first_claim");
        assert_eq!(b[1]["classification"], "relearning");
        assert_eq!(b[0]["incarnation"], 1);
        assert_eq!(b[1]["incarnation"], 2);
        check_cut(&before, &after, &b, raft);
        let mut fresh = a[0].clone();
        let mut again = b[1].clone();
        for r in [&mut fresh, &mut again] {
            let f = r.as_object_mut().unwrap();
            f.remove("classification");
            f.remove("seq");
        }
        assert_eq!(fresh, again);
        println!(
            "{algorithm}: same calls, same saves. At {} Two asks to commit Ada in both runs. At {} the next claim is classified as {} or {}.",
            b[0]["when"], a[0]["when"], a[0]["classification"], b[1]["classification"]
        );
    }
    Ok(())
}
