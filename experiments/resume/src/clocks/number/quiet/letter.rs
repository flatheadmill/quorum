//! Close or open Two's door on one particular letter. Let Zero die
//! after sending it or live to see the next heartbeat. No second client.
use super::*;
mod needed;

fn sent(raft: bool) -> u64 {
    if raft { 32 } else { 26 }
}

fn run(raft: bool, first: &str, back: u64, stop: bool) -> Result<Tape> {
    let mut s = start(raft, first)?;
    if stop {
        assert!(s.run(sent(raft))?);
        s.crash(NodeId(0))?;
    }
    assert!(s.run(back)?);
    let disk = &s.persistent()[&NodeId(2)];
    if raft {
        let entries: Vec<_> = disk.iter().filter_map(|r| r.get("entry")).collect();
        assert_eq!(entries, [&json!(["noop"])]);
    } else {
        assert_eq!(
            disk,
            &[json!({"record":"promised","ballot":[1,0],"from_slot":0})]
        );
    }
    s.recover(NodeId(2))?;
    assert!(s.run(140)?);
    close_film(s)
}

fn learned(t: &Tape, raft: bool, who: &str) -> Option<u64> {
    let page = if raft {
        json!(["cmd", ask(who, 1)])
    } else {
        ask(who, 1)
    };
    t.rows
        .iter()
        .find(|r| {
            r.what == "result"
                && r.why == "commit"
                && r.fields["outcome"] == "fulfilled"
                && r.fields["node"] == 2
                && r.fields["entry"] == page
        })
        .map(|r| r.when)
}

#[test]
fn last_letter() -> Result<()> {
    let out = env::var_os("LETTER_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    for raft in [false, true] {
        let label = if raft { "raft" } else { "paxos" };
        let at = sent(raft);
        let mut ada = BTreeMap::new();
        for first in ["Ada", "Bob"] {
            let original = film(raft, Quiet, first)?;
            let send = original
                .rows
                .iter()
                .position(|r| {
                    r.when == at
                        && r.what == "result"
                        && r.why == "send"
                        && r.fields["node"] == 0
                        && r.fields["to"] == 2
                })
                .unwrap();
            let letter = &original.rows[send].fields;
            let prefix = tape::encode(&original.rows[..=send]);
            for stop in [false, true] {
                for back in at..=at + 1 {
                    let t = run(raft, first, back, stop)?;
                    let name = format!(
                        "{label}-{}-{back}-{first}",
                        if stop { "stop" } else { "live" }
                    );
                    write(dir, &format!("{name}.jsonl"), &tape::encode(&t.rows));
                    assert!(tape::encode(&t.rows[..=send]) == prefix);
                    let delivery = t
                        .rows
                        .iter()
                        .find(|r| {
                            matches!(r.what.as_str(), "arrive" | "drop")
                                && r.fields["message_id"] == letter["message_id"]
                        })
                        .unwrap();
                    assert_eq!(delivery.when, at + 1);
                    assert_eq!(delivery.what, if back == at { "arrive" } else { "drop" });
                    assert_eq!(delivery.fields["message"], letter["message"]);
                    let time = learned(&t, raft, first);
                    let (difference, commit) = match (raft, back == at, stop) {
                        (_, true, _) => (Some(at + 1), Some(at + 1)),
                        (true, false, false) => (Some(37), Some(37)),
                        (true, false, true) => (Some(70), Some(70)),
                        (false, false, false) => (None, None),
                        (false, false, true) => (Some(47), Some(49)),
                    };
                    assert_eq!(time, commit);
                    let view = desk(&t);
                    if first == "Ada" {
                        ada.insert((stop, back), view);
                    } else {
                        let other = &ada[&(stop, back)];
                        if let Some(when) = difference {
                            let (a, b) = view.iter().zip(other).find(|(a, b)| a != b).unwrap();
                            for r in [a, b] {
                                assert_eq!(r["what"], "arrive");
                                assert_eq!(r["when"], when);
                                assert_eq!(r["from"], i32::from(stop && back > at));
                            }
                        } else {
                            assert!(other == &view);
                            let mail: Vec<_> = view
                                .iter()
                                .filter(|r| {
                                    r["what"] == "arrive" && r["when"].as_u64().unwrap() > back
                                })
                                .collect();
                            assert_eq!(mail.len(), 29);
                            assert!(mail.iter().all(|r| r["message"]["type"] == "heartbeat"));
                        }
                    }
                    println!(
                        "{name}: message {} {}, first command {time:?}",
                        letter["message_id"], delivery.what
                    );
                }
            }
        }
        // Keep Zero up. Is the observed recovery boundary special?
        let mut sweep = Vec::new();
        for back in 24..=37 {
            let t = run(raft, "Ada", back, false)?;
            let time = learned(&t, raft, "Ada");
            let expected = if raft {
                Some(match back {
                    24..=28 => 29,
                    29..=32 => 33,
                    33..=36 => 37,
                    _ => 41,
                })
            } else {
                (back < 27).then_some(27)
            };
            assert_eq!(time, expected, "{label}, return {back}");
            if raft && back == 24 {
                write(dir, "raft-live-24-Ada.jsonl", &tape::encode(&t.rows));
                assert!(t.rows.iter().any(|r| r.when == 25
                    && r.what == "result"
                    && r.why == "save"
                    && r.fields["node"] == 2
                    && r.fields["record"]["entry"] == json!(["cmd", ask("Ada", 1)])));
                assert!(t.rows.iter().any(|r| r.when == 29
                    && r.what == "arrive"
                    && r.fields["to"] == 2
                    && r.fields["message"]["entries"] == json!([])
                    && r.fields["message"]["leader_commit"] == 1));
            }
            sweep.push(time);
        }
        println!("{label} back at 24..=37: {sweep:?}");
    }
    slow_one(dir)?;
    Ok(())
}

// One's vote is safely on disk. Move only the return letter past the
// next retry. Does Two have to vote? Does Zero need to hear that vote?
fn slow_one(dir: Option<&Path>) -> Result<()> {
    let mut observers = None;
    for release in 31..=35 {
        let mut s = start(false, "Ada")?;
        s.partition(NodeId(1), NodeId(0), release - 24)?;
        assert!(s.run(32)?);
        s.recover(NodeId(2))?;
        assert!(s.run(140)?);
        let t = close_film(s)?;
        write(
            dir,
            &format!("reply-{release}.jsonl"),
            &tape::encode(&t.rows),
        );
        let vote = |id| {
            t.rows
                .iter()
                .find(|r| {
                    r.what == "result"
                        && r.why == "save"
                        && r.fields["node"] == id
                        && r.fields["outcome"] == "fulfilled"
                        && r.fields["record"]["record"] == "accepted"
                })
                .map(|r| r.when)
        };
        let commit = t
            .rows
            .iter()
            .find(|r| r.what == "result" && r.why == "commit" && r.fields["node"] == 0)
            .unwrap();
        let parent = t
            .rows
            .iter()
            .find(|r| {
                r.what == "dispatch" && r.fields["input_id"] == commit.fields["parent_input_id"]
            })
            .unwrap();
        let seen = learned(&t, false, "Ada");
        assert_eq!((vote(0), vote(1)), (Some(25), Some(25)));
        assert_eq!(vote(2), (release > 32).then_some(33));
        assert_eq!(parent.fields["message"]["type"], "accepted");
        assert_eq!(parent.fields["from"], if release <= 34 { 1 } else { 2 });
        assert_eq!(commit.when, release.min(34));
        assert_eq!(seen, (release > 31).then_some(commit.when + 1));
        if release >= 34 {
            let pair = desks(&t, &[1, 2]);
            assert!(observers.get_or_insert_with(|| pair.clone()) == &pair);
        }
        println!(
            "reply {release}: voted {:?} {:?} {:?}, Zero hears {} at {}, Two learns {seen:?}",
            vote(0),
            vote(1),
            vote(2),
            parent.fields["from"],
            commit.when
        );
    }
    Ok(())
}
mod book;
