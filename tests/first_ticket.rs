//! Ada has her ticket. Is her first order still on its way?
#[path = "support/letters.rs"]
mod letters;
#[path = "support/live.rs"]
mod live;
#[path = "first_ticket/read.rs"]
mod read;

use live::{Cut, Live, ONE, ZERO, endpoints};
use quorum::{
    NodeId,
    release::{self, Frame, Service},
    time::LocalTime,
};
use serde_json::json;
use std::{collections::VecDeque, fs, path::Path};

const TWO: NodeId = NodeId(2);
const ADA: NodeId = NodeId(3);

struct Road {
    zero: Live,
    one: Live,
    ada: Live,
    mail: Vec<(NodeId, Frame)>,
}

impl Road {
    // A FIFO bag for the desks, including self-mail. The peer comes
    // from the outlet we just drained, not the contents of a frame.
    // Hold Two's mail throughout. Ada opens hers when we ask.
    fn drain(&mut self, sender: NodeId, letters: Vec<Frame>) {
        let mut bag: VecDeque<_> = letters.into_iter().map(|f| (sender, f)).collect();
        let mut turns = 0;
        while let Some((from, frame)) = bag.pop_front() {
            let to = frame.to;
            let desk = match to {
                ZERO => &mut self.zero,
                ONE => &mut self.one,
                TWO => continue,
                ADA => {
                    self.mail.push((from, frame));
                    continue;
                }
                _ => panic!("unexpected address {to:?}"),
            };
            turns += 1;
            assert!(turns < 256, "desk mail failed to drain");
            let sent = desk.hear(from, frame);
            bag.extend(sent.into_iter().map(|f| (to, f)));
        }
    }

    fn open_mail(&mut self, expected: &[u64]) {
        // Check the order in the bag. Never select a reply by its stamp.
        assert_eq!(self.mail.len(), expected.len());
        for ((from, frame), &attempt) in self.mail.drain(..).zip(expected) {
            assert_eq!(from, ZERO);
            assert_eq!(frame.message["attempt"], attempt);
            assert_eq!(frame.message["ticket"]["number"], 1);
            assert!(self.ada.hear(from, frame).is_empty());
        }
    }

    fn stop(self) {
        assert!(self.mail.is_empty());
        self.ada.stop();
        self.zero.stop();
        self.one.stop();
    }
}

// Take the first submission out of circulation, if there is one.
// Only Ada's notebook supplies the work and the stamp for the retry.
fn retry(dir: &Path, protocol: &'static str, cut: Cut) -> (Road, Vec<Frame>) {
    let [zero, one, ada] = endpoints(
        dir,
        protocol,
        &format!("one-order-{protocol}-delivered"),
        [ZERO, ONE, ADA],
    );
    let name = json!({"customer":"Ada","order":1});
    let first = ada.interrupt(
        |due| {
            assert!(due.is_none());
            Service::Prompt {
                observed_at: LocalTime(1),
                value: json!({"name":name,"work":"regular"}),
            }
        },
        |to, _| to == ZERO,
        cut,
    );
    let mut road = Road {
        zero: zero.start(),
        one: one.start(),
        ada: ada.start(),
        mail: vec![],
    };
    let opening = road.zero.wake();
    road.drain(ZERO, opening);
    assert!(road.mail.is_empty());
    let retry = road.ada.input(|observed_at| Service::Prompt {
        observed_at,
        value: json!({"retry":name,"at":ZERO}),
    });
    assert_eq!(retry.len(), 1);
    assert_eq!(retry[0].message["attempt"], 8);
    road.drain(ADA, retry);
    assert_eq!(road.mail.len(), 1);
    (road, first)
}

fn same(left: &Path, right: &Path) {
    for file in ["0", "1", "3"] {
        let bytes = fs::read(left.join(file)).unwrap();
        assert!(
            bytes == fs::read(right.join(file)).unwrap(),
            "{file} distinguishes {left:?} from {right:?}"
        );
        release::check(&bytes).unwrap();
    }
}

fn play(root: &Path, protocol: &'static str) {
    let dir = root.join(protocol);
    fs::create_dir(&dir).unwrap();
    let refused = dir.join("refused");
    let held = dir.join("held");
    let twin = dir.join("twin");

    let (mut road, nothing) = retry(&refused, protocol, Cut::BeforeHandoff);
    assert!(nothing.is_empty());
    road.open_mail(&[8]);
    road.stop();

    let (mut road, seven) = retry(&held, protocol, Cut::InFlush);
    assert_eq!(seven.len(), 1);
    assert_eq!(seven[0].message["attempt"], 7);
    road.open_mail(&[8]);
    read::at_cut(&refused, &held);

    road.drain(ADA, seven);
    road.open_mail(&[7]);
    road.stop();
    read::after(&refused, &held);

    // What if Zero has answered BOTH attempts before Ada opens either reply?
    let (mut road, seven) = retry(&twin, protocol, Cut::InFlush);
    road.drain(ADA, seven);
    road.open_mail(&[8, 7]);
    road.stop();
    same(&held, &twin);
}

#[test]
fn is_her_first_order_still_on_its_way() {
    let root = live::directory("first-ticket");
    println!("Journals: {}", root.display());
    play(&root, "raft");
    play(&root, "paxos");
    if std::env::var_os("KEEP_FIRST_TICKET").is_none() {
        fs::remove_dir_all(root).unwrap();
    }
}
