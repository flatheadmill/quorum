//! Can they give it away?
//! Zero and One elect Zero. After the cut, can an empty Two lead One?
//! The membership never changes. Each bag knows only its two live desks.
#[path = "survivors/fold.rs"]
mod fold;
#[path = "survivors/fold_read.rs"]
mod fold_read;
#[path = "support/letters.rs"]
mod letters;
#[path = "support/live.rs"]
pub mod live;
#[path = "survivors/read.rs"]
mod read;

#[path = "support/road.rs"]
mod road;

use live::{Endpoint, Live, ONE, ZERO, endpoints};
use quorum::NodeId;
use road::{ADA, Letter, Road, TWO, Until};
use serde_json::json;
use std::{fs, path::Path};

fn open(ada: &mut Live, (from, frame): Letter, desk: NodeId, attempt: u64, number: u64) {
    assert_eq!(from, desk);
    assert_eq!(frame.message["attempt"], attempt);
    assert_eq!(frame.message["ticket"]["number"], number);
    assert!(ada.hear(from, frame).is_empty());
}

// Only Ada stays live. The courier keeps no old letter for the survivors.
fn opening(dir: &Path) -> (Live, Endpoint, Endpoint) {
    first_order(dir, "raft")
}

fn first_order(dir: &Path, protocol: &'static str) -> (Live, Endpoint, Endpoint) {
    let [zero, one, two, customer] = endpoints(
        dir,
        protocol,
        &format!("one-order-{protocol}-delivered"),
        [ZERO, ONE, TWO, ADA],
    );
    let mut ada = customer.start();
    let mut road = Road::start((ZERO, &zero), (ONE, &one));
    road.wake(ZERO);
    let order = json!({"name":{"customer":"Ada","order":1},"work":"regular"});
    let sent = road.submit(&mut ada, order);
    // Don't carry any Chosen announcements behind the first reply.
    let [first] = road
        .drain(ZERO, sent, Until::Reply)
        .try_into()
        .expect("one reply");
    open(&mut ada, first, ZERO, 7, 1);
    road.stop();
    (ada, one, two)
}

// A new pair and an empty bag. Stop with the reply in the courier's hands.
fn second_order(ada: &mut Live, one: &Endpoint, two: &Endpoint) -> (Road, Letter) {
    let mut road = Road::start((ONE, one), (TWO, two));
    road.wake(ONE);
    let second = road.offer(ada, ONE);
    (road, second)
}

fn finish(mut ada: Live, mut road: Road, desk: NodeId, second: Letter) {
    open(&mut ada, second, desk, 8, 2);

    // Only now does Ada mention the name on her first ticket.
    let name = json!({"customer":"Ada","order":1});
    let old = road.ask(&mut ada, json!({"retry":name,"at":desk}));
    open(&mut ada, old, desk, 9, 1);
    road.stop();
    ada.stop();
}

fn play(dir: &Path) {
    let (mut ada, one, two) = opening(dir);
    read::at_cut(dir);
    let (road, second) = second_order(&mut ada, &one, &two);
    finish(ada, road, ONE, second);
    read::after(dir);
}

fn raft_two_first(dir: &Path) {
    let (mut ada, one, two) = opening(dir);
    read::at_cut(dir);
    let mut road = Road::start((ONE, &one), (TWO, &two));
    road.wake(TWO);
    road.wake(TWO); // Now Two knows the term. It still lacks the log.
    road.wake(ONE);
    let second = road.offer(&mut ada, ONE);
    finish(ada, road, ONE, second);
    read::raft_two_first(dir);
}

fn paxos(dir: &Path) {
    let (mut ada, one, two) = first_order(dir, "paxos");
    read::paxos_at_cut(dir);
    let mut road = Road::start((ONE, &one), (TWO, &two));
    road.wake(TWO);
    let second = road.offer(&mut ada, TWO);
    finish(ada, road, TWO, second);
    read::paxos_after(dir);
}

#[test]
fn can_they_give_it_away() {
    let root = live::directory("survivors");
    println!("Journals: {}", root.display());
    play(&root.join("raft"));
    raft_two_first(&root.join("raft-two-first"));
    paxos(&root.join("paxos"));
    read::contrasts(&root);
    if std::env::var_os("KEEP_SURVIVORS").is_none() {
        fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn whose_file_do_you_open() {
    let root = live::directory("fold");
    println!("Journals: {}", root.display());
    fold::play(&root);
    fold_read::compare(&root);
    if std::env::var_os("KEEP_FOLD").is_none() {
        fs::remove_dir_all(root).unwrap();
    }
}
