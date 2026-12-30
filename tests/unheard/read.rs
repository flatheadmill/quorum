//! Read everything the operator has before looking at the displaced disk.
#[path = "../support/letters.rs"]
mod letters;
use quorum::{release, tape::Event};
use serde_json::{Value, json};
use std::{fs, path::Path};

fn job(n: u64) -> Value {
    let work = if n == 2 { "rush" } else { "regular" };
    json!({"name":{"customer":"Ada","order":n},"work":work})
}

fn saves(page: &[Event]) -> impl Iterator<Item = &Value> {
    page.iter()
        .filter(|e| e.what == "attempt" && e.why == "save")
        .map(|e| &e.fields["record"])
}

// Only slot one is in dispute. Look for votes, not announcements.
fn vote(proposer: usize, order: u64) -> Value {
    json!({"protocol":{"record":"accepted","ballot":[1,proposer],"slot":1,"value":job(order)}})
}

fn pair(root: &Path, partner: usize, second: u64) -> [Vec<Event>; 4] {
    let files =
        |case: &str| ["0", "1", "2", "3"].map(|name| fs::read(root.join(case).join(name)).unwrap());
    let miss = files("miss");
    let won = files("won");
    assert!(miss == won, "the operator can distinguish the pasts");
    // One pass checks both collections: even the letters fit.
    let rows = letters::read(&miss);
    for (id, page) in rows.iter().enumerate() {
        assert_eq!(page[0].fields["spec"]["node"], id);
    }
    let two = &rows[2];
    let promise = two
        .iter()
        .find(|r| {
            r.what == "dispatch"
                && r.why == "message"
                && r.fields["from"] == partner
                && r.fields["message"]["type"] == "promise"
        })
        .unwrap();
    let mut reports = vec![json!({"ballot":[1,0],"slot":0,"value":job(1)})];
    if partner == 0 {
        reports.push(json!({"ballot":[1,0],"slot":1,"value":job(2)}));
    }
    assert_eq!(promise.fields["message"]["accepted"], json!(reports));
    for voter in [partner, 2] {
        assert!(saves(&rows[voter]).any(|s| s == &vote(2, second)));
    }
    // Only the returning pair print this page. Neither sends a
    // reply to attempt 8, even when the page is for job two.
    for (id, desk) in rows[..3].iter().enumerate() {
        let mut pages = saves(desk).filter(|s| s["published"]["slot"] == 1);
        if id == partner || id == 2 {
            assert_eq!(
                pages.next().unwrap()["published"]["ticket"],
                json!({"number":2,"order":job(second)})
            );
        }
        assert!(pages.next().is_none());
        assert!(!desk.iter().any(|r| r.what == "attempt"
            && r.why == "send"
            && r.fields["to"] == 3
            && r.fields["message"]["attempt"] == 8));
    }
    // Ada hears only about jobs one and three. Neither notebook
    // shows two different jobs with the same number.
    let receipts: Vec<_> = saves(&rows[3])
        .filter_map(|s| s.get("accepted"))
        .cloned()
        .collect();
    let number = if second == 2 { 3 } else { 2 };
    assert_eq!(
        receipts,
        [
            json!({"attempt":7,"ticket":{"number":1,"order":job(1)}}),
            json!({"attempt":9,"ticket":{"number":number,"order":job(3)}})
        ]
    );
    rows
}

pub fn compare(root: &Path) {
    let with_one = pair(&root.join("one"), 1, 3);
    let with_zero = pair(&root.join("zero"), 0, 2);

    // Take the two old files that never reopened. Zero accepted in
    // both pasts. One's available copy cannot show a second vote.
    let old_zero = &with_one[0];
    let backup = &with_zero[1];
    let old = vote(0, 2);
    assert!(saves(old_zero).any(|s| s == &old));
    assert!(!saves(backup).any(|s| s == &old));
    assert!(with_zero[0].starts_with(old_zero));
    assert!(with_one[1].starts_with(backup));

    // Only the experimenter has this evidence. In Won the two
    // acceptances chose job two before the backup replaced One.
    let disk = fs::read(root.join("displaced/one")).unwrap();
    assert!(disk == fs::read(root.join("displaced/zero")).unwrap());
    assert!(disk.starts_with(&fs::read(root.join("zero/won/1")).unwrap()));
    let original = release::check(&disk).unwrap().saves;
    assert!(original.contains(&old));
    assert!(!original.iter().any(|r| r["published"]["slot"] == 1));
}
