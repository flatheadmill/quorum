//! The road keeps the mailbag. This reader gets only the stopped files.
use crate::letters::read;
use quorum::tape::Event;
use serde_json::{Value, json};
use std::{fs, path::Path};

type Files = [Vec<u8>; 4];

fn saves(page: &[Event]) -> impl Iterator<Item = &Value> {
    // These are the records a replacement would inherit, not intentions.
    page.iter()
        .filter(|r| r.what == "attempt" && r.why == "save")
        .map(|r| &r.fields["record"])
}

// Put a voter's initials on the slip at most once per ballot.
fn initials(desks: &[Vec<Event>], ballot: [u64; 2], order: &Value) -> Vec<usize> {
    let vote = json!({"record":"accepted","ballot":ballot,"slot":0,"value":order});
    desks
        .iter()
        .enumerate()
        .filter(|(_, page)| saves(page).any(|record| record["protocol"] == vote))
        .map(|(node, _)| node)
        .collect()
}

fn check(files: &Files, old: &[usize], heard: bool) {
    let rows = read(files);
    for (id, page) in rows.iter().enumerate() {
        // The slip uses completed saves. Here every attempt has a result.
        assert!(
            quorum::release::check(&files[id])
                .unwrap()
                .open_attempts
                .is_empty()
        );
        assert_eq!(page[0].fields["spec"]["node"], id);
    }
    let order = json!({"name":{"customer":"Ada","order":1},"work":"regular"});
    let ticket = json!({"number":1,"order":order});
    assert_eq!(initials(&rows[..3], [1, 0], &order), old);
    assert_eq!(initials(&rows[..3], [1, 2], &order), [1, 2]);
    let page = json!({"published":{"slot":0,"ticket":ticket}});
    for desk in &rows[1..3] {
        assert!(saves(desk).any(|r| r == &page));
    }
    let answers: Vec<_> = rows[3]
        .iter()
        .filter(|r| r.what == "dispatch" && r.why == "message")
        .collect();
    assert_eq!(answers.len(), usize::from(heard));
    let reply = json!({"attempt":7,"ticket":ticket});
    if heard {
        assert_eq!(answers[0].fields["message"], reply);
    }
    assert_eq!(saves(&rows[3]).any(|r| r["accepted"] == reply), heard);
}

pub fn compare(root: &Path) {
    let [a, b, c] = ["A", "B", "C"]
        .map(|case| ["0", "1", "2", "3"].map(|name| fs::read(root.join(case).join(name)).unwrap()));
    check(&a, &[1], false);
    check(&b, &[0, 1], false);
    check(&c, &[0, 1], true);

    // Start with B. Neither survivor distinguishes ANY pair. Open
    // either flap and there's still a second story that fits.
    for voter in [1, 2] {
        assert!(a[voter] == b[voter] && b[voter] == c[voter]);
    }
    assert!(a[3] == b[3] && b[3] != c[3]);
    assert!(a[0] != b[0] && b[0] == c[0]);
}
