//! Read the past before asking who came back.
#[path = "../support/letters.rs"]
mod letters;

use quorum::{release::Frame, tape::Event};
use serde_json::{Value, json};
use std::path::Path;

fn saves(page: &[Event]) -> impl Iterator<Item = &Value> {
    page.iter()
        .filter(|r| r.what == "attempt" && r.why == "save")
        .map(|r| &r.fields["record"])
}

fn tickets(page: &[Event]) -> Vec<&Value> {
    saves(page)
        .filter_map(|v| v.get("published")?.get("ticket"))
        .collect()
}

pub fn check(dir: &Path, crease: &[Vec<u8>; 4], reply: &Frame) {
    let past = letters::read(crease);
    assert_eq!(past[2].len(), 1);
    let first = json!({"name":{"customer":"Ada","order":1},"work":"regular"});
    let second = json!({"name":{"customer":"Ada","order":2},"work":"rush"});
    let accepted = json!({"record":"accepted","ballot":[1,0],"slot":0,"value":first});
    let mut voted = [false; 2];
    for (id, page) in past[..2].iter().enumerate() {
        assert!(tickets(page).is_empty());
        voted[id] = saves(page).any(|r| r["protocol"] == accepted);
    }

    let files = super::files(dir);
    let rows = letters::read(&files);
    let two = &rows[2];
    // Check the old choice before asking who came back. Neither
    // old desk needed to hear a reply for that choice to bind Two.
    if voted == [true, true] {
        let page = json!({"published":{"slot":0,"ticket":{"order":first,"number":1}}});
        assert!(saves(two).any(|record| record == &page));
    }

    // Identify the returning voter by the file that continued.
    let partner = match (files[0] != crease[0], files[1] != crease[1]) {
        (true, false) => 0,
        (false, true) => 1,
        _ => panic!("exactly one old desk must return"),
    };
    let name = format!("{}{}-{partner}", u8::from(voted[0]), u8::from(voted[1]));
    assert_eq!(dir.file_name().unwrap(), name.as_str());

    let promises: Vec<_> = two
        .iter()
        .filter(|r| {
            r.what == "dispatch" && r.why == "message" && r.fields["message"]["type"] == "promise"
        })
        .collect();
    assert_eq!(promises.len(), 2);
    let report = promises
        .iter()
        .find(|r| r.fields["from"] == partner)
        .unwrap();
    let own = promises.iter().find(|r| r.fields["from"] == 2).unwrap();
    assert_eq!(own.fields["message"]["accepted"], json!([]));
    let mut expected = vec![];
    let mut history = vec![];
    if voted[partner] {
        history.push(json!({"ballot":[1,0],"slot":0,"value":first}));
        expected.push(json!({"number":1,"order":first}));
    }
    assert_eq!(report.fields["message"]["accepted"], json!(history));
    let next = json!({"number":expected.len()+1,"order":second});
    expected.push(next.clone());
    for id in [partner, 2] {
        assert_eq!(tickets(&rows[id]), expected.iter().collect::<Vec<_>>());
    }
    assert_eq!(reply.message, json!({"attempt":8,"ticket":next}));
    assert!(
        two.iter().any(|r| r.what == "attempt"
            && r.why == "send"
            && letters::sent_frame(two, r) == *reply)
    );
}

// Change only the absent desk's vote. Even the complete files of
// everybody still in the room must fit both histories.
pub fn compare(root: &Path) {
    for (left, right, absent) in [
        ("00-0", "01-0", 1),
        ("10-0", "11-0", 1),
        ("00-1", "10-1", 0),
        ("01-1", "11-1", 0),
    ] {
        let a = super::files(&root.join(left));
        let b = super::files(&root.join(right));
        for id in 0..4 {
            assert_eq!(a[id] != b[id], id == absent, "{left} vs {right}, file {id}");
        }
    }
}
