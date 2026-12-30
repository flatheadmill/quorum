//! What can the two files tell us without asking the courier?
//! These particular runs have two intact histories. A missing origin
//! in an arbitrary pair of prefixes wouldn't be a contradiction.
use quorum::{
    Result,
    release::{self, EffectId},
    tape::{self, Event},
};
use std::{fs, path::Path};

// Local line numbers, never times or input numbers across the desks.
struct Crossing {
    sent: u64,
    heard: u64,
}

fn crossings(sender: &[Event], receiver: &[Event]) -> Result<Vec<Crossing>> {
    let mut edges = vec![];
    for r in receiver
        .iter()
        .filter(|r| r.what == "dispatch" && r.why == "message")
    {
        let id: EffectId = r.get("origin")?;
        assert_eq!(sender[0].fields["run"], id.run);
        let mut matches = sender.iter().filter(|s| {
            s.what == "attempt"
                && s.why == "send"
                && s.fields["node"] == id.node.0
                && s.fields["incarnation"] == id.incarnation.0
                && s.fields["parent_input_id"] == id.input_id.0
                && s.fields["index"] == id.index
        });
        let s = matches.next().expect("no such attempt in the other file");
        assert!(matches.next().is_none());
        assert_eq!(s.fields["to"], r.fields["to"]);
        assert_eq!(s.fields["message"], r.fields["message"]);
        edges.push(Crossing {
            sent: s.seq + 1,
            heard: r.seq + 1,
        });
    }
    Ok(edges)
}

// In a cycle take the last send on Zero. The next return to Zero
// must land before that send, or we couldn't complete the cycle.
// This shortcut needs exactly two lanes.
fn circle(out: &[Crossing], back: &[Crossing]) -> Option<[u64; 4]> {
    for a in out {
        for b in back {
            if b.heard < a.sent && a.heard < b.sent {
                return Some([b.heard, a.sent, a.heard, b.sent]);
            }
        }
    }
    None
}

fn journal(path: &Path) -> Result<Vec<Event>> {
    let bytes = fs::read(path).unwrap();
    release::check(&bytes)?;
    let rows = tape::decode(&bytes)?;
    for start in rows
        .iter()
        .filter(|r| r.what == "dispatch" && r.why == "start")
    {
        assert_eq!(start.fields["live"], true);
    }
    Ok(rows)
}

pub fn check(dir: &Path) -> Result<()> {
    let zero = journal(&dir.join("0"))?;
    let one = journal(&dir.join("1"))?;
    let out = crossings(&zero, &one)?;
    let back = crossings(&one, &zero)?;
    assert!(!out.is_empty());
    assert_eq!(circle(&out, &back), None);
    Ok(())
}

// In two acyclic lanes, is a line on one necessarily before a
// line on the other? A path must cross in this direction at least
// once. Its first crossing suffices: it can't get back to an
// earlier line of the same file without making a circle.
fn before(a: u64, b: u64, across: &[Crossing]) -> bool {
    across.iter().any(|e| a <= e.sent && e.heard <= b)
}

pub fn must_one_have_heard_first(dir: &Path) -> Result<bool> {
    let zero = journal(&dir.join("0"))?;
    let one = journal(&dir.join("1"))?;
    let out = crossings(&zero, &one)?;
    let back = crossings(&one, &zero)?;
    assert_eq!(circle(&out, &back), None);
    let restart = one
        .iter()
        .find(|r| r.why == "start" && r.fields["incarnation"] == 1)
        .unwrap()
        .seq
        + 1;
    let grant = |rows: &[Event]| {
        let mut votes = rows.iter().filter(|r| {
            r.what == "dispatch"
                && r.why == "message"
                && r.fields["message"]["type"] == "pre_vote_response"
                && r.fields["message"]["granted"] == true
        });
        let row = votes.next().unwrap();
        assert!(votes.next().is_none());
        row.seq + 1
    };
    let z = grant(&zero);
    let o = grant(&one);
    // One wrote the grant before restarting. Yet the restart itself
    // had already reached Zero by way of a different letter.
    let sent = back.iter().find(|e| e.heard == z).unwrap().sent;
    assert!(sent < restart);
    assert!(before(restart, z, &back));
    assert!(!before(z, o, &out));
    Ok(before(o, z, &back))
}
