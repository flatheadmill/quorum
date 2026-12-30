//! Start at Ada's ticket. Which record at One made that answer possible?
use crate::letters::{read, sent_frame};
use quorum::{release, tape::Event};
use serde_json::{Value, json};
use std::{fs, path::Path};

fn files(dir: &Path) -> [Vec<u8>; 4] {
    ["0", "1", "2", "3"].map(|name| fs::read(dir.join(name)).unwrap())
}

fn order(n: u64) -> Value {
    json!({"name":{"customer":"Ada","order":n},"work":if n==1 {"regular"} else {"rush"}})
}

fn ticket(n: u64) -> Value {
    json!({"number":n,"order":order(n)})
}

fn publications(page: &[Event]) -> Vec<Value> {
    page.iter()
        .filter(|r| r.what == "result" && r.why == "save")
        .filter_map(|r| {
            r.fields["record"]
                .get("published")?
                .get("ticket")
                .filter(|t| !t.is_null())
                .cloned()
        })
        .collect()
}

// Return the sending turn, from its incoming letter up to the Send.
// Don't search for a similar payload. Identical letters can be sent twice.
fn turn<'a>(page: &'a [Event], receipt: &Event) -> &'a [Event] {
    let origin = receipt.get::<release::EffectId>("origin").unwrap();
    let end = page
        .iter()
        .position(|r| r.what == "attempt" && r.why == "send" && sent_frame(page, r).id == origin)
        .unwrap();
    let start = page[..end]
        .iter()
        .rposition(|r| r.what == "dispatch")
        .unwrap();
    assert_eq!(page[start].why, "message");
    &page[start..=end]
}

fn opening(dir: &Path) -> [Vec<Event>; 4] {
    let [zero, one, two, ada] = read(&files(dir));
    assert_eq!(two.len(), 1);
    assert_eq!(publications(&zero), [ticket(1)]);
    assert!(publications(&one).is_empty());
    let note = ada.last().unwrap();
    assert_eq!(note.what, "result");
    assert_eq!(
        note.fields["record"],
        json!({"accepted":{"attempt":7,"ticket":ticket(1)}})
    );
    [zero, one, two, ada]
}

pub fn at_cut(dir: &Path) {
    let [zero, one, _, ada] = opening(dir);
    let receipt = ada.iter().rfind(|r| r.what == "dispatch").unwrap();
    let leader = turn(&zero, receipt);
    assert_eq!(leader[0].fields["message"]["success"], true);
    assert_eq!(leader[0].fields["message"]["match_index"], 1);
    assert_eq!(publications(leader), [ticket(1)]);
    let follower = turn(&one, &leader[0]);
    assert!(
        follower
            .iter()
            .any(|r| r.what == "result" && r.why == "save" && command(r))
    );
}

fn command(r: &Event) -> bool {
    r.fields["record"]["protocol"]["entry"] == json!(["cmd", order(1)])
}

fn tickets(ada: &[Event]) {
    let answers: Vec<_> = ada
        .iter()
        .filter(|r| r.what == "result" && r.why == "save")
        .map(|r| &r.fields["record"])
        .filter(|v| v.get("accepted").is_some() || v.get("duplicate").is_some())
        .cloned()
        .collect();
    assert_eq!(
        answers,
        [
            json!({"accepted":{"attempt":7,"ticket":ticket(1)}}),
            json!({"accepted":{"attempt":8,"ticket":ticket(2)}}),
            json!({"duplicate":{"attempt":9,"ticket":ticket(1)}}),
        ]
    );
}

pub fn after(dir: &Path) -> Vec<Event> {
    let [zero, one, two, ada] = read(&files(dir));
    assert_eq!(publications(&zero), [ticket(1)]);
    tickets(&ada);
    assert_eq!(publications(&one), [ticket(1), ticket(2)]);
    assert!(
        two.iter()
            .any(|r| r.what == "result" && r.why == "save" && command(r))
    );
    two
}

// Substitute old storage, not a simulated crash. Save the original.
// Move one line at a time across two different boundaries.
pub fn contrasts(root: &Path) {
    for (effect, through) in [
        ("save", false),
        ("save", true),
        ("send", false),
        ("send", true),
    ] {
        let side = if through { "through" } else { "before" };
        rollback(&root.join(format!("{side}-{effect}")), effect, through);
    }
}

fn rollback(dir: &Path, effect: &str, through: bool) {
    let (mut ada, one, two) = super::opening(dir);
    at_cut(dir);
    let [zero, original, _, _] = read(&files(dir));
    let receipt = zero.iter().rfind(|r| r.what == "dispatch").unwrap();
    let ack = turn(&original, receipt);
    let append = ack
        .iter()
        .find(|r| r.what == "attempt" && r.why == "save" && command(r))
        .unwrap();
    let boundary = if effect == "save" {
        append
    } else {
        ack.last().unwrap()
    };
    let keep = boundary.seq as usize + usize::from(through);
    let saved = effect == "send" || through;
    let path = dir.join("1");
    let copy = dir.join("original");
    fs::rename(&path, &copy).unwrap();
    let prefix: String = fs::read_to_string(copy)
        .unwrap()
        .split_inclusive('\n')
        .take(keep)
        .collect();
    fs::write(path, prefix).unwrap();
    let disk = one.check();
    assert_eq!(disk.open_attempts.len(), usize::from(through));
    assert_eq!(disk.saves.contains(&append.fields["record"]), saved);

    let (road, (from, reply)) = super::second_order(&mut ada, &one, &two);
    // Stop at the courier. The desk has already made its promise.
    assert_eq!(from, super::ONE);
    let number = if saved { 2 } else { 1 };
    assert_eq!(
        reply.message,
        json!({"attempt":8,"ticket":{"order":order(2),"number":number}})
    );
    road.stop();
    ada.stop();

    // All four local histories replay in every case. Only a complete
    // Send attempt can explain Zero's receipt, even without a result.
    if effect == "send" && through {
        read(&files(dir));
        assert_eq!(
            one.check().open_attempts,
            [receipt.get::<release::EffectId>("origin").unwrap()]
        );
    }
    let pages = files(dir).map(|bytes| {
        release::check(&bytes).unwrap();
        quorum::tape::decode(&bytes).unwrap()
    });

    let origin = receipt.get::<release::EffectId>("origin").unwrap();
    assert_eq!(
        pages[1].iter().any(|r| r.what == "attempt"
            && r.why == "send"
            && sent_frame(&pages[1], r).id == origin),
        effect == "send" && through
    );
    assert_eq!(
        publications(&pages[1]).last(),
        Some(&reply.message["ticket"])
    );
}

fn messages<'a>(page: &'a [Event], kind: &str) -> Vec<&'a Event> {
    page.iter()
        .filter(|r| {
            r.what == "dispatch" && r.why == "message" && r.fields["message"]["type"] == kind
        })
        .collect()
}

pub fn raft_two_first(dir: &Path) {
    let two = after(dir);
    let refusals = messages(&two, "pre_vote_response");
    assert_eq!(refusals.len(), 2);
    for (i, r) in refusals.iter().enumerate() {
        let m = &r.fields["message"];
        assert_eq!(r.fields["from"], 1);
        assert_eq!(m["granted"], false);
        assert_eq!(m["term"], 1);
        assert_eq!(m["round"]["prospective"], i + 1);
        assert_eq!(m["round"]["last"]["index"], -1);
    }
}

fn first_acceptance() -> Value {
    json!({"ballot":[1,0],"slot":0,"value":order(1)})
}

pub fn paxos_at_cut(dir: &Path) {
    let [zero, one, _, ada] = opening(dir);
    let receipt = ada.iter().rfind(|r| r.what == "dispatch").unwrap();
    let leader = turn(&zero, receipt);
    assert_eq!(publications(leader), [ticket(1)]);
    let mut accepted = first_acceptance();
    accepted["type"] = json!("accepted");
    assert_eq!(leader[0].fields["message"], accepted);
    let voter = turn(&one, &leader[0]);
    let mut record = first_acceptance();
    record["record"] = json!("accepted");
    assert!(voter.iter().any(|r| r.what == "result"
        && r.why == "save"
        && r.fields["record"]["protocol"] == record));
}

pub fn paxos_after(dir: &Path) {
    let [zero, one, two, ada] = read(&files(dir));
    tickets(&ada);
    assert_eq!(publications(&zero), [ticket(1)]);
    assert_eq!(publications(&one), [ticket(1), ticket(2)]);
    assert_eq!(publications(&two), [ticket(1), ticket(2)]);

    // The desk with no history learns of the order in a Promise,
    // not a Chosen, not a reminder from Ada. Its own report is empty.
    let promises = messages(&two, "promise");
    assert_eq!(promises.len(), 2);
    for p in promises {
        let reports = match p.get::<u64>("from").unwrap() {
            1 => vec![first_acceptance()],
            2 => vec![],
            _ => panic!("absent voter"),
        };
        assert_eq!(p.fields["message"]["accepted"], json!(reports));
        assert_eq!(p.fields["message"]["ballot"], json!([1, 2]));
    }
    let issue = messages(&one, "accept")
        .into_iter()
        .find(|r| r.fields["from"] == 2)
        .unwrap();
    assert_eq!(
        issue.fields["message"],
        json!({"type":"accept","ballot":[1,2],"slot":0,"value":order(1)})
    );
    let campaign = turn(&two, issue);
    assert_eq!(campaign[0].fields["message"]["type"], "promise");
    let before = two
        .iter()
        .position(|r| r.what == "dispatch" && r.why == "message" && r.fields["from"] == 3)
        .unwrap();
    assert_eq!(publications(&two[..before]), [ticket(1)]);
}
