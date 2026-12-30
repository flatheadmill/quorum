//! The reader gets the three desks' files, never the bag of mail.
use quorum::{
    release::{self, EffectId, Frame},
    tape::{self, Event},
};
use serde_json::{Value, json};
use std::{fs, path::Path};

fn pages(dir: &Path) -> [Vec<u8>; 3] {
    ["0", "1", "3"].map(|name| fs::read(dir.join(name)).unwrap())
}

// Read aloud. Stop each reader at a receipt until the corresponding
// Send attempt has been read. This includes letters to oneself.
// An open attempt counts. Seeing one is NOT proof of delivery.
fn read(files: &[Vec<u8>; 3]) -> [Vec<Event>; 3] {
    let rows = files.each_ref().map(|bytes| {
        let report = release::check(bytes).unwrap();
        assert_eq!(report.uncertified_answers, 0);
        tape::decode(bytes).unwrap()
    });
    let mut next = [0; 3];
    let mut sent = Vec::new();
    loop {
        let before = next;
        for (lane, page) in rows.iter().enumerate() {
            while let Some(row) = page.get(next[lane]) {
                if row.what == "dispatch" && row.why == "start" {
                    assert_eq!(row.fields["live"], true);
                }
                if row.what == "dispatch" && row.why == "client" {
                    assert_eq!(row.fields["to"], 3, "only Ada gets a prompt");
                }
                if row.what == "dispatch" && row.why == "message" {
                    let frame = Frame {
                        id: row.get("origin").unwrap(),
                        to: row.get("to").unwrap(),
                        message: row.value("message").unwrap(),
                    };
                    if !sent.contains(&frame) {
                        break;
                    }
                }
                if row.what == "attempt" && row.why == "send" {
                    sent.push(Frame {
                        id: EffectId {
                            run: page[0].get("run").unwrap(),
                            node: row.get("node").unwrap(),
                            incarnation: row.get("incarnation").unwrap(),
                            input_id: row.get("parent_input_id").unwrap(),
                            index: row.get("index").unwrap(),
                        },
                        to: row.get("to").unwrap(),
                        message: row.value("message").unwrap(),
                    });
                }
                next[lane] += 1;
            }
        }
        if before == next {
            break;
        }
    }
    assert_eq!(next, rows.each_ref().map(Vec::len), "no reader can advance");
    rows
}

fn notes(page: &[Event]) -> Vec<Value> {
    page.iter()
        .filter(|r| r.what == "result" && r.why == "save")
        .map(|r| r.value("record").unwrap())
        .collect()
}

pub fn at_cut(refused: &Path, held: &Path) {
    let files = pages(refused);
    for (a, b) in files.iter().zip(pages(held)) {
        assert!(*a == b, "a desk can tell the roads apart");
    }
    let [zero, one, ada] = read(&files);
    for (page, node) in [(&zero, 0), (&one, 1), (&ada, 3)] {
        assert_eq!(page[0].fields["spec"]["node"], node);
    }
    let prompts: Vec<_> = ada
        .iter()
        .filter(|r| r.what == "dispatch" && r.why == "client")
        .map(|r| r.value("message").unwrap())
        .collect();
    assert_eq!(prompts.len(), 2);
    let order = &prompts[0];
    assert_eq!(order["name"]["customer"], "Ada");
    assert!(order["work"].is_string());
    assert_eq!(prompts[1], json!({"retry":order["name"],"at":0}));
    let ticket = json!({"order":order,"number":1});
    assert_eq!(
        notes(&ada),
        [
            json!({"asked":{"attempt":7,"submit":order}}),
            json!({"retrying":{"at":0,"request":{"attempt":8,"submit":order}}}),
            json!({"accepted":{"attempt":8,"ticket":ticket}}),
        ]
    );
    let asks: Vec<_> = zero
        .iter()
        .filter(|r| r.what == "dispatch" && r.why == "message" && r.fields["from"] == 3)
        .map(|r| r.value("message").unwrap())
        .collect();
    assert_eq!(asks, [json!({"attempt":8,"submit":order})]);
    // A Raft no-op can occupy a page but can't take ticket one.
    for desk in [&zero, &one] {
        let tickets: Vec<_> = notes(desk)
            .into_iter()
            .filter_map(|v| {
                v.get("published")?
                    .get("ticket")
                    .filter(|t| !t.is_null())
                    .cloned()
            })
            .collect();
        // Raft's last Append brought the order but not news of its
        // own commitment. There has been no subsequent heartbeat.
        let raft_follower = desk[0].fields["spec"]["node"] == 1
            && desk[0].fields["spec"]["config"]["protocol"]["algorithm"] == "raft-time/1";
        if raft_follower {
            assert!(tickets.is_empty());
            assert!(
                notes(desk)
                    .iter()
                    .any(|n| n["protocol"]["entry"] == json!(["cmd", order]))
            );
        } else {
            assert_eq!(tickets, std::slice::from_ref(&ticket));
        }
    }
}

pub fn after(refused: &Path, held: &Path) {
    let before = pages(refused);
    let after = pages(held);
    for (a, b) in before.iter().zip(&after) {
        assert!(b.starts_with(a));
    }
    let [zero, one, ada] = read(&after);
    let [old_zero, old_one, old_ada] = read(&before);
    assert_eq!(one.len(), old_one.len());
    let reply = &zero[old_zero.len()..];
    let receipt = &ada[old_ada.len()..];
    let accepted = &notes(&old_ada)[2]["accepted"]["ticket"];
    let late = json!({"attempt":7,"ticket":accepted});
    assert_eq!(
        reply[0].fields["message"],
        json!({"attempt":7,"submit":accepted["order"]})
    );
    let report = release::check(&before[2]).unwrap();
    assert_eq!(report.open_attempts.len(), 1);
    assert_eq!(
        release::check(&after[2]).unwrap().open_attempts,
        report.open_attempts
    );
    assert_eq!(reply[0].fields["origin"], json!(report.open_attempts[0]));
    assert_eq!(reply[0].fields["origin"]["incarnation"], 0);
    assert_eq!(reply[0].fields["origin"]["node"], 3);
    assert_eq!(receipt[0].fields["message"], late);
    // No second proposal, page, or dispatch. Just a reply and a note.
    for (tail, kind) in [(reply, "send"), (receipt, "save")] {
        let shape: Vec<_> = tail
            .iter()
            .map(|r| (r.what.as_str(), r.why.as_str()))
            .collect();
        assert_eq!(
            shape,
            [
                ("dispatch", "message"),
                ("desire", kind),
                ("close", "receive"),
                ("attempt", kind),
                ("result", kind)
            ]
        );
    }
    assert_eq!(notes(receipt), [json!({"duplicate":late})]);
}
