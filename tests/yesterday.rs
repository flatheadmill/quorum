//! Can yesterday's question still get a yes?
//! Only the road chooses which letters to hold. The desks supply
//! every question and answer, including the one that gets no reply.
#[path = "yesterday/read.rs"]
mod read;
#[path = "yesterday/road.rs"]
mod road;

use quorum::{Incarnation, NodeId, release::Frame, tape};
use road::{Desk, Live, ONE, ZERO, desks, take};
use serde_json::json;
use std::{
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};

// A gets out even though Zero fails in flush. Keep it for later.
// Reopen the same file and let the new Zero ask B.
fn questions(zero: &Desk, kind: &str) -> (Live, Frame, Frame) {
    let a = zero.first_question(kind);
    let mut live = zero.start();
    let b = take(live.wake(), ONE, kind);
    assert_eq!(a.id.incarnation, Incarnation(0));
    assert_eq!(b.id.incarnation, Incarnation(1));
    assert_eq!(zero.check().open_attempts, std::slice::from_ref(&a.id));
    (live, a, b)
}

fn old_prepare(dir: &Path, promise: bool) {
    let [zero, one] = desks(dir, "paxos");
    let (sender, a, b) = questions(&zero, "prepare");
    sender.stop();
    assert_eq!(a.message["ballot"], json!([1, 0]));
    assert_eq!(b.message["ballot"], json!([2, 0]));

    if promise {
        // Stop at the reply, not the Save. The Promise never leaves.
        one.stop_before_reply(b);
        let saved = one.check().saves;
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0]["protocol"]["record"], "promised");
        assert_eq!(saved[0]["protocol"]["ballot"], json!([2, 0]));
    } else {
        one.start().stop(); // B stays on the road.
        assert!(one.check().saves.is_empty());
    }

    let mut replacement = one.start();
    let answer = replacement.hear(ZERO, a);
    replacement.stop();
    assert_eq!(answer.len(), 1);
    if promise {
        let no = take(answer, ZERO, "nack");
        assert_eq!(no.message["rejected_ballot"], json!([1, 0]));
        assert_eq!(no.message["promised_ballot"], json!([2, 0]));
    } else {
        let yes = take(answer, ZERO, "promise");
        assert_eq!(yes.message["ballot"], json!([1, 0]));
    }
    one.check();
}

fn polls(zero: &Desk) -> (Live, Frame, Frame) {
    let (live, a, b) = questions(zero, "pre_vote");
    // Same candidate, log and prospective term. Only the token changed.
    let mut round = a.message["round"].clone();
    assert_eq!(round["prospective"], 1);
    assert_ne!(round["token"], b.message["round"]["token"]);
    round["token"] = b.message["round"]["token"].clone();
    assert_eq!(round, b.message["round"]);
    (live, a, b)
}

fn advisory(desk: &mut Live, peer: NodeId, poll: Frame, grant: bool) -> Frame {
    let round = poll.message["round"].clone();
    let reply = take(desk.hear(peer, poll), peer, "pre_vote_response");
    assert_eq!(reply.message["round"], round);
    assert_eq!(reply.message["granted"], grant);
    assert_eq!(reply.message["term"], if grant { 0 } else { 1 });
    reply
}

fn election(letters: Vec<Frame>, candidate: NodeId, peer: NodeId) -> Frame {
    let request = take(letters, peer, "request_vote");
    assert_eq!(request.message["candidate"], candidate.0);
    assert_eq!(request.message["term"], 1);
    request
}

fn vote(desk: &mut Live, peer: NodeId, request: Frame, grant: bool) {
    let answer = take(desk.hear(peer, request), peer, "request_vote_response");
    assert_eq!(answer.message["term"], 1);
    assert_eq!(answer.message["granted"], grant);
    // Don't return the vote to the candidate.
}

// Unlike a Promise, a pre-vote grant binds no successor. Use the
// same interruption at the reply as in the Multi-Paxos experiment.
fn old_poll(dir: &Path, deliver: bool) {
    let [zero, one] = desks(dir, "raft");
    let (sender, a, b) = polls(&zero);
    sender.stop();
    if deliver {
        one.stop_before_reply(b);
    } else {
        one.start().stop();
    }
    assert!(one.check().saves.is_empty());
    let mut replacement = one.start();
    advisory(&mut replacement, ZERO, a, true);
    replacement.stop();
    assert!(one.check().saves.is_empty());
}

fn sting(dir: &Path) {
    let [zero, one] = desks(dir, "raft");
    let (mut waiting, a, b) = polls(&zero);
    let mut first = one.start();
    let old = advisory(&mut first, ZERO, b, true);
    first.stop();
    let mut second = one.start();
    let fresh = advisory(&mut second, ZERO, a, true);
    assert_eq!(old.id.incarnation, Incarnation(0));
    assert_eq!(fresh.id.incarnation, Incarnation(1));

    // The new One answers the old question. No output, and a
    // completed empty answer witnessed before we give Zero anything else.
    assert!(waiting.hear(ONE, fresh).is_empty());
    let rows = tape::decode(&fs::read(dir.join("0")).unwrap()).unwrap();
    let last = rows.last().unwrap();
    assert_eq!(last.what, "close");
    assert_eq!(last.fields["count"], 0);

    // One's previous life answered the current question.
    election(waiting.hear(ONE, old), ZERO, ONE);
    waiting.stop();
    second.stop();
    assert!(one.check().saves.is_empty());
    zero.check();
}

// Merely returning the pre-vote grant to Zero changes nothing at One.
// What if the real vote request gets BACK to One before the restart?
fn before_restart(dir: &Path, deliver_vote_request: bool) {
    let [zero, one] = desks(dir, "raft");
    let (mut waiting, a, b) = polls(&zero);
    let mut first = one.start();
    let yes = advisory(&mut first, ZERO, b, true);
    let request = election(waiting.hear(ONE, yes), ZERO, ONE);
    if deliver_vote_request {
        vote(&mut first, ZERO, request, true);
    }
    first.stop();
    waiting.stop();
    let mut second = one.start();
    advisory(&mut second, ZERO, a, !deliver_vote_request);
    second.stop();
    one.check();
    zero.check();
}

enum Order {
    DenialFirst,
    GrantFirst,
    GrantBeforeCampaign,
}

// One starts its OWN poll while its old yes to B is in transit.
// Zero grants it without abandoning B. Both grants are now on the road.
fn rival(dir: &Path, order: Order, restart: bool) {
    let [zero, one] = desks(dir, "raft");
    let (mut waiting, a, b) = polls(&zero);
    let mut rival = one.start();
    let yes = advisory(&mut rival, ZERO, b, true);
    if restart {
        rival.stop();
        rival = one.start();
    }
    let poll = take(rival.wake(), ZERO, "pre_vote");
    let grant = advisory(&mut waiting, ONE, poll, true);
    let campaign = || {
        let request = election(rival.hear(ZERO, grant), ONE, ZERO);
        let no = advisory(&mut rival, ZERO, a, false);
        (request, no)
    };

    let (from_one, from_zero) = match order {
        Order::DenialFirst => {
            let (request, no) = campaign();
            // Stale answer, new term. Zero leaves its poll without voting.
            assert!(waiting.hear(ONE, no).is_empty());
            let saved = zero.check().saves;
            assert_eq!(saved.len(), 2);
            assert_eq!(
                saved[0]["protocol"],
                json!({"record":"current_term","term":1})
            );
            assert_eq!(saved[1]["protocol"]["record"], "cleared_vote");
            assert!(waiting.hear(ONE, yes).is_empty());
            (request, None)
        }
        Order::GrantFirst => {
            let (request, no) = campaign();
            // One has already refused A when Zero takes the old yes to B.
            assert_eq!(one.check().saves[1]["protocol"]["voted_for"], ONE.0);
            let other = election(waiting.hear(ONE, yes), ZERO, ONE);
            assert!(waiting.hear(ONE, no).is_empty());
            (request, Some(other))
        }
        Order::GrantBeforeCampaign => {
            // Same two journals, but One hasn't even voted for itself yet.
            assert!(one.check().saves.is_empty());
            let other = election(waiting.hear(ONE, yes), ZERO, ONE);
            let (request, no) = campaign();
            assert!(waiting.hear(ONE, no).is_empty());
            (request, Some(other))
        }
    };
    // Two candidates means two refusals, not two leaders.
    vote(&mut waiting, ONE, from_one, from_zero.is_none());
    if let Some(request) = from_zero {
        vote(&mut rival, ZERO, request, false);
    }
    rival.stop();
    waiting.stop();
    one.check();
    zero.check();
}

fn directory() -> PathBuf {
    for n in 0u64.. {
        let path =
            std::env::temp_dir().join(format!("quorum-yesterday-{}-{n}", std::process::id()));
        match fs::create_dir(&path) {
            Ok(()) => return path,
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => panic!("creating {}: {e}", path.display()),
        }
    }
    unreachable!()
}

#[test]
fn can_yesterdays_question_still_get_a_yes() {
    let root = directory();
    println!("Journals: {}", root.display());
    old_prepare(&root.join("paxos-held"), false);
    old_prepare(&root.join("paxos-promised"), true);
    old_poll(&root.join("raft-held"), false);
    old_poll(&root.join("raft-interrupted"), true);
    sting(&root.join("raft-sting"));
    before_restart(&root.join("raft-vote-held"), false);
    before_restart(&root.join("raft-vote-delivered"), true);
    rival(&root.join("raft-rival-held"), Order::GrantFirst, true);
    rival(&root.join("raft-rival-first"), Order::DenialFirst, true);
    rival(
        &root.join("raft-rival-no-restart"),
        Order::GrantFirst,
        false,
    );
    rival(
        &root.join("raft-rival-twin"),
        Order::GrantBeforeCampaign,
        true,
    );
    for (left, right, desk) in [
        ("raft-held", "raft-interrupted", "0"),
        ("paxos-held", "paxos-promised", "0"),
        ("raft-vote-held", "raft-vote-delivered", "0"),
        ("raft-sting", "raft-vote-held", "1"),
        ("raft-rival-held", "raft-rival-twin", "0"),
        ("raft-rival-held", "raft-rival-twin", "1"),
    ] {
        assert!(
            fs::read(root.join(left).join(desk)).unwrap()
                == fs::read(root.join(right).join(desk)).unwrap(),
            "desk {desk} distinguishes {left} from {right}"
        );
    }

    for entry in fs::read_dir(&root).unwrap() {
        read::check(&entry.unwrap().path()).unwrap();
    }
    assert!(!read::must_one_have_heard_first(&root.join("raft-rival-held")).unwrap());
    assert!(read::must_one_have_heard_first(&root.join("raft-rival-first")).unwrap());
    if std::env::var_os("KEEP_YESTERDAY").is_none() {
        fs::remove_dir_all(root).unwrap();
    }
}
