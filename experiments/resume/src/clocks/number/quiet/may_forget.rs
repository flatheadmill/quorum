//! May stop answering, or must stop answering?
//!
//! Two has the right number for A1. Give a second copy of Ada's notebook
//! to someone at that desk at step 87. In which film is it still all right
//! to say the number? If retirement just ends the obligation to repeat an
//! answer, both. If the majority's retirement forbids repeating it, Two
//! can't tell. No query, acknowledgement or deletion is on these tapes.
use super::*;

fn release(id: u64) -> V {
    json!({"customer":"Ada","order":id,"request":"retire"})
}

fn film(raft: bool, first: u64) -> Result<Tape> {
    let mut h = scenarios::header(if raft { "R.stale.0000" } else { "P.cold.0000" })?;
    h.scenario = "may-forget".into();
    let mut s = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory)?;
    let [zero, one, two] = [0, 1, 2].map(NodeId);
    let cmd = |v: V| if raft { v } else { propose(v) };
    s.spawn_all()?;
    for (at, id) in [(24, 1), (40, 2), (56, 4)] {
        assert!(s.run(at)?);
        s.client_message(zero, cmd(ask("Ada", id)))?;
    }
    assert!(s.run(72)?);
    for peer in [zero, one] {
        s.partition(peer, two, 40)?;
        s.partition(two, peer, 40)?;
    }
    s.client_message(zero, cmd(release(first)))?;
    assert!(s.run(88)?);
    s.client_message(zero, cmd(release(3 - first)))?;
    assert!(s.run(160)?);
    close_film(s)
}

// This is a question about a prefix, not a lookup delivered to a machine.
// Keep the historical number and the permission to stop remembering it apart.
fn read(t: &Tape, raft: bool, node: i32, through: u64) -> (usize, Vec<u64>) {
    let mut entries = BTreeMap::new();
    let mut retired = vec![];
    let mut next = 0;
    for r in t.rows.iter().take_while(|r| r.when <= through) {
        if r.what != "result" || r.why != "commit" || r.fields["node"] != node {
            continue;
        }
        assert_eq!(r.fields["outcome"], "fulfilled");
        assert_eq!(r.fields["slot"], next);
        next += 1;
        let mut v = &r.fields["entry"];
        if raft {
            if next == 1 {
                assert_eq!(v, &json!(["noop"]));
                continue;
            }
            assert_eq!(v[0], "cmd");
            v = &v[1];
        }
        if v["request"] == "retire" {
            let id = v["order"].as_u64().unwrap();
            assert_eq!(*v, release(id));
            retired.push(id);
        } else {
            assert!(retired.is_empty());
            entries.insert(Slot(entries.len() as u64), v.clone());
        }
    }
    assert_eq!(
        entries.values().cloned().collect::<Vec<_>>(),
        [ask("Ada", 1), ask("Ada", 2), ask("Ada", 4)]
    );
    let numbers = tickets(&entries);
    assert_eq!(numbers, [1, 2, 3]);
    retired.sort();
    (numbers[0], retired)
}

#[test]
fn may_forget() -> Result<()> {
    let out = env::var_os("MAY_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    for raft in [false, true] {
        let name = if raft { "raft" } else { "paxos" };
        let mut first_view: Option<Vec<V>> = None;
        for first in [1, 2] {
            let t = film(raft, first)?;
            write(
                dir,
                &format!("{name}-{first}.jsonl"),
                &tape::encode(&t.rows),
            );
            let view = desk(&t);
            if let Some(old) = &first_view {
                let (a, b) = old.iter().zip(&view).find(|(a, b)| a != b).unwrap();
                for (r, id) in [(a, 1), (b, 2)] {
                    assert_eq!(r["what"], "arrive");
                    assert_eq!(r["when"], 112);
                    let m = &r["message"];
                    if raft {
                        assert_eq!(m["entries"][0][1], json!(["cmd", release(id)]));
                    } else {
                        assert_eq!(m["type"], "accept");
                        assert_eq!(m["value"], release(id));
                    }
                }
                println!(
                    "{name}: Two's first difference is line {}",
                    a["seq"].as_u64().unwrap() + 1
                );
            } else {
                first_view = Some(view);
            }
            for node in [0, 1] {
                assert_eq!(read(&t, raft, node, 87), (1, vec![first]));
                assert_eq!(read(&t, raft, node, 111), (1, vec![1, 2]));
            }
            assert_eq!(read(&t, raft, 2, 87), (1, vec![]));
            assert_eq!(read(&t, raft, 2, 111), (1, vec![]));
            for node in [0, 1, 2] {
                assert_eq!(read(&t, raft, node, 160), (1, vec![1, 2]));
            }
            println!(
                "{name} at 87: A1 was #1. Zero and One learned retire(A{first}), Two saw neither retirement."
            );
        }
    }
    Ok(())
}
