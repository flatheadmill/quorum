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

use live::{Endpoint, Live, ONE, ZERO, endpoints};
use quorum::{
    NodeId,
    release::{Frame, Service},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    fs,
    path::Path,
};

const TWO: NodeId = NodeId(2);
const ADA: NodeId = NodeId(3);

// The address comes from the sending outlet, not the frame.
type Letter = (NodeId, Frame);

struct Road {
    desks: BTreeMap<NodeId, Live>,
}

impl Road {
    fn start(first: (NodeId, &Endpoint), other: (NodeId, &Endpoint)) -> Self {
        let (id, first) = first;
        let (peer, other) = other;
        Self {
            desks: BTreeMap::from([(id, first.start()), (peer, other.start())]),
        }
    }

    fn wake(&mut self, id: NodeId) {
        let letters = self.desks.get_mut(&id).unwrap().wake();
        assert!(self.drain(id, letters).is_empty());
    }

    // Deliver even self-mail. Drop letters to the absent voter; none
    // can carry an old order into a later life. Keep Ada's replies.
    fn drain(&mut self, sender: NodeId, letters: Vec<Frame>) -> Vec<Letter> {
        let mut bag: VecDeque<_> = letters.into_iter().map(|f| (sender, f)).collect();
        let mut replies = vec![];
        let mut turns = 0;
        while let Some((from, frame)) = bag.pop_front() {
            let to = frame.to;
            if to == ADA {
                replies.push((from, frame));
                // The first journey ends at Ada. Zero has handed its
                // letters out in order. Discard everything behind her
                // reply, including any Chosen announcements.
                if self.desks.contains_key(&ZERO) {
                    break;
                }
            } else if let Some(desk) = self.desks.get_mut(&to) {
                turns += 1;
                assert!(turns < 256, "desk mail failed to drain");
                let sent = desk.hear(from, frame);
                bag.extend(sent.into_iter().map(|f| (to, f)));
            } else {
                assert!(matches!(to, ZERO | ONE | TWO));
            }
        }
        replies
    }

    fn ask(&mut self, ada: &mut Live, value: Value) -> Letter {
        let question = ada.input(|observed_at| Service::Prompt { observed_at, value });
        let [answer] = self.drain(ADA, question).try_into().expect("one reply");
        answer
    }

    fn offer(&mut self, ada: &mut Live, desk: NodeId) -> Letter {
        let order = json!({"name":{"customer":"Ada","order":2},"work":"rush"});
        self.ask(ada, json!({"offer":order,"at":desk}))
    }

    fn stop(self) {
        for desk in self.desks.into_values() {
            desk.stop();
        }
    }
}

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
    let first = road.ask(&mut ada, order);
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
