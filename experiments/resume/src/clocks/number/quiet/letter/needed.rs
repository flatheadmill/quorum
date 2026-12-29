//! In the stopped films could the new leader manage without Two?
use super::*;

fn second_letter(raft: bool, needed: bool, back: u64) -> Result<Tape> {
    let mut s = start(raft, "Ada")?;
    let [zero, two] = [0, 2].map(NodeId);
    assert!(s.run(sent(raft))?);
    s.crash(zero)?;
    assert!(s.run(sent(raft) + 1)?);
    if needed {
        // Repeat paxos-stop-27 until Two votes in One's new campaign.
        // Its reply is already in the mail. Close the door again.
        s.recover(two)?;
        assert!(s.run(47)?);
        s.crash(two)?;
    } else {
        // Return Zero instead. Zero and One can manage on their own.
        s.recover(zero)?;
    }
    assert!(s.run(back)?);
    s.recover(two)?;
    assert!(s.run(140)?);
    close_film(s)
}

#[test]
fn needed_vote() -> Result<()> {
    let out = env::var_os("NEEDED_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    let mut prefixes = BTreeMap::new();
    for (raft, needed, back, expected) in [
        (false, false, 40, Some(41)),
        (false, false, 41, None),
        (false, false, 52, None),
        (false, true, 48, Some(49)),
        (false, true, 49, None),
        (true, false, 72, Some(76)),
    ] {
        let t = second_letter(raft, needed, back)?;
        let name = if raft {
            "raft"
        } else if needed {
            "needed"
        } else {
            "spare"
        };
        write(dir, &format!("{name}-{back}.jsonl"), &tape::encode(&t.rows));
        let commit = learned(&t, raft, "Ada");
        assert_eq!(commit, expected);
        println!("{name}-{back} Two learns {commit:?}");
        if raft {
            assert!(t.rows.iter().any(|r| r.what == "dispatch"
                && r.why == "message"
                && r.when == 75
                && r.fields["from"] == 2
                && r.fields["to"] == 0
                && r.fields["message"]["type"] == "append_entries_response"
                && r.fields["message"]["success"] == false));
            continue;
        }
        let ballot = if needed { json!([1, 1]) } else { json!([2, 0]) };
        let voters: Vec<_> = t.rows.iter().filter(|r| r.what == "result" && r.why == "save"
            && r.fields["outcome"] == "fulfilled" && r.fields["record"] ==
            json!({"record":"accepted", "ballot":ballot, "slot":0, "value":ask("Ada", 1)}))
            .map(|r| r.get::<i32>("node").unwrap()).collect();
        assert_eq!(voters, if needed { [1, 2] } else { [0, 1] });
        let i = t
            .rows
            .iter()
            .position(|r| {
                r.what == "result"
                    && r.why == "send"
                    && r.fields["to"] == 2
                    && r.fields["message"]["type"] == "chosen"
                    && r.fields["message"]["ballot"] == ballot
            })
            .unwrap();
        let letter = &t.rows[i];
        assert_eq!(letter.when, if needed { 48 } else { 40 });
        let parent = t
            .rows
            .iter()
            .find(|r| {
                r.what == "dispatch" && r.fields["input_id"] == letter.fields["parent_input_id"]
            })
            .unwrap();
        assert_eq!(parent.fields["message"]["type"], "accepted");
        assert_eq!(parent.fields["from"], voters[1]);
        let prefix = tape::encode(&t.rows[..=i]);
        assert!(prefixes.entry(needed).or_insert_with(|| prefix.clone()) == &prefix);
        let delivery = t
            .rows
            .iter()
            .find(|r| {
                matches!(r.what.as_str(), "arrive" | "drop")
                    && r.fields["message_id"] == letter.fields["message_id"]
            })
            .unwrap();
        assert_eq!(
            delivery.what,
            if back == letter.when {
                "arrive"
            } else {
                "drop"
            }
        );
    }
    Ok(())
}
