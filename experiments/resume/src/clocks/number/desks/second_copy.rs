//! Two packets from a returning Raft leader. It will hear neither answer.
use super::*;

fn cut_one(save: bool, bob: bool) -> Result<Tape> {
    let [zero, one, two] = [0, 1, 2].map(NodeId);
    let mut s = open_raft(1, false)?;
    assert!(s.run(21)?);
    assert_eq!(copies_on_disk(&s), [0]);
    s.crash(zero)?;
    s.crash(two)?;
    s.arm_crash(one, s.next_input_id(), usize::from(save))?;
    assert!(s.run(22)?);
    assert!(s.pending().is_empty());
    assert_eq!(copies_on_disk(&s), if save { vec![0, 1] } else { vec![0] });

    s.recover(one)?;
    s.recover(two)?;
    assert!(s.run(46)?);
    assert_eq!(
        copies_on_disk(&s),
        if save { vec![0, 1, 2] } else { vec![0] }
    );
    assert!(s.chosen().values().all(|v| v.is_empty()));
    if bob {
        s.client_message(one, raft::propose(ask("Bob", 1)))?;
    }
    check_raft(s, zero)
}

#[test]
fn second_copy() -> Result<()> {
    let out = env::var_os("COPY_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    let original = raft_desk(1, false)?;
    let n = original.rows.partition_point(|r| r.when <= 21);
    let through_sends = tape::encode(&original.rows[..n]);
    write(dir, "original.jsonl", &tape::encode(&original.rows));
    for save in [false, true] {
        for bob in [false, true] {
            let t = cut_one(save, bob)?;
            assert_eq!(tape::encode(&t.rows[..n]), through_sends);
            assert!(t.rows.iter().any(|r| r.what == "dispatch"
                && r.why == "message"
                && r.fields["from"] == 2
                && r.fields["to"] == 1
                && r.fields["message"]
                    == json!({"term":3,"type":"request_vote_response","vote_granted":true})));
            let name = format!(
                "{}-{}",
                if save { "after" } else { "before" },
                if bob { "bob" } else { "quiet" }
            );
            write(dir, &format!("{name}.jsonl"), &tape::encode(&t.rows));
            let book = after_bob::counter(&t, 1);
            println!(
                "{name}: original through line {n}, One reads {:?}",
                tickets(&book)
            );
            assert!(after_bob::counter(&t, 0).is_empty());
            assert_eq!(after_bob::counter(&t, 2), book);
            let expected = match (save, bob) {
                (_, false) => vec![],
                (false, true) => vec![ask("Bob", 1)],
                (true, true) => vec![ask("Ada", 1), ask("Bob", 1)],
            };
            assert!(book.values().cloned().eq(expected));
        }
    }
    Ok(())
}
