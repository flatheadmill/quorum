//! The operator can see One, Two and Ada. Keep Zero's journal
//! and the displaced disk off the table until the comparison.
#[path = "../support/letters.rs"]
mod letters;

use quorum::{release, tape};
use serde_json::{Value, json};
use std::{fs, path::Path};

fn files(dir: &Path) -> [Vec<u8>; 4] {
    ["0", "1", "2", "3"].map(|n| fs::read(dir.join(n)).unwrap())
}

fn saves(bytes: &[u8]) -> Vec<Value> {
    release::check(bytes).unwrap().saves
}

fn book(bytes: &[u8]) -> Vec<Value> {
    saves(bytes)
        .into_iter()
        .filter_map(|v| v.get("published").cloned())
        .collect()
}

fn receipts(bytes: &[u8]) -> Vec<Value> {
    saves(bytes)
        .into_iter()
        .filter_map(|v| v.get("accepted").cloned())
        .collect()
}

fn ticket(job: u64, number: u64) -> Value {
    let work = if job == 2 { "rush" } else { "regular" };
    json!({"number":number,"order":{"name":{"customer":"Ada","order":job},"work":work}})
}

pub fn compare(root: &Path) {
    let miss = files(&root.join("miss"));
    let won = files(&root.join("won"));
    let intact = files(&root.join("intact"));
    let backup = fs::read(root.join("won/backup")).unwrap();
    let before = fs::read(root.join("won/before")).unwrap();

    // Even after job three gets a ticket, the working files on
    // the honest road and the rollback road are indistinguishable.
    assert!(miss[1] == won[1] && miss[2] == won[2]);
    assert!(miss[3] == before && won[3].starts_with(&before));
    assert!(won[1].starts_with(&backup));
    let restored = tape::decode(&won[1]).unwrap();
    assert_eq!(tape::decode(&backup).unwrap().len(), 40);
    assert_eq!(restored[40].why, "start");
    assert_eq!(tape::decode(&won[2]).unwrap()[40].why, "start");
    assert_eq!(tape::decode(&before).unwrap()[24].why, "client");
    assert_eq!(
        receipts(&before),
        [
            json!({"attempt":7,"ticket":ticket(1,1)}),
            json!({"attempt":9,"ticket":ticket(3,2)})
        ]
    );

    // Both honest collections replay together. Compare the first
    // victory on job two with exactly the same victory before rollback.
    letters::read(&miss);
    letters::read(&intact);
    let absent = fs::read(root.join("won/absent")).unwrap();
    assert_eq!(tape::decode(&absent).unwrap().len(), 48);
    assert!(won[0] == intact[0]);
    assert!(intact[1].starts_with(&absent) && absent.starts_with(&backup));
    assert_eq!(book(&backup), [json!({"slot":0,"ticket":ticket(1,1)})]);
    assert_eq!(book(&backup), book(&absent));

    // Zero isn't in the room. Its receipt identifies a letter from
    // One that the restored disk can't account for.
    let zero = tape::decode(&won[0]).unwrap();
    let heard = zero
        .iter()
        .find(|r| {
            r.what == "dispatch"
                && r.why == "message"
                && r.fields["from"] == 1
                && r.fields["message"]["type"] == "accepted"
                && r.fields["message"]["slot"] == 1
        })
        .unwrap();
    let origin = heard.get::<release::EffectId>("origin").unwrap();
    let sent = |page: &[tape::Event]| {
        page.iter().any(|r| {
            r.what == "attempt" && r.why == "send" && letters::sent_frame(page, r).id == origin
        })
    };
    assert!(sent(&tape::decode(&absent).unwrap()));
    assert!(!sent(&restored));

    let vote = json!({"protocol":{"record":"accepted","slot":1,"ballot":[1,0],"value":ticket(2,2)["order"]}});
    assert!(saves(&won[0]).contains(&vote));
    assert!(saves(&absent).contains(&vote));
    assert!(!saves(&won[1]).contains(&vote));
    let replacement = json!({"protocol":{"record":"accepted","slot":1,"ballot":[1,2],"value":ticket(3,2)["order"]}});
    for id in [1, 2] {
        assert!(saves(&won[id]).contains(&replacement));
    }

    // Before the courier returns, the desks have already printed
    // two different orders on the same page.
    for (id, job) in [(0, 2), (1, 3), (2, 3)] {
        assert_eq!(book(&won[id])[1], json!({"slot":1,"ticket":ticket(job,2)}));
    }

    // Local replay accepts even Ada's two different tickets numbered
    // two. She checks by name. Her late receipt exposes the collision.
    let late = json!({"attempt":8,"ticket":ticket(2,2)});
    let mut expected = receipts(&before);
    expected.push(late.clone());
    assert_eq!(receipts(&won[3]), expected);
    assert_eq!(
        receipts(&intact[3]),
        [
            json!({"attempt":7,"ticket":ticket(1,1)}),
            json!({"attempt":9,"ticket":ticket(3,3)}),
            late
        ]
    );

    // The courier didn't invent the late answer. It names a real
    // Send from Zero, the same one Ada heard on the intact road.
    let last_letter = |bytes: &[u8]| {
        tape::decode(bytes)
            .unwrap()
            .into_iter()
            .rfind(|r| r.what == "dispatch" && r.why == "message")
            .unwrap()
    };
    let old = last_letter(&intact[3]);
    let heard = last_letter(&won[3]);
    assert_eq!(heard.fields["origin"], old.fields["origin"]);
    assert_eq!(heard.fields["message"], old.fields["message"]);
}
