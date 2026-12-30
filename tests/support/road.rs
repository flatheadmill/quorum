//! One turn at a time, in outlet order. Stop at Ada's reply or
//! keep her mail while the voters finish talking.
use crate::live::{Endpoint, Live, ONE, ZERO};
use quorum::{
    NodeId,
    release::{Frame, Service},
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};

pub enum Until {
    Reply,
    Empty,
}

pub const TWO: NodeId = NodeId(2);
pub const ADA: NodeId = NodeId(3);

// The address comes from the sending outlet, not the frame.
pub type Letter = (NodeId, Frame);

pub fn open(ada: &mut Live, (from, frame): Letter, desk: NodeId, attempt: u64, number: u64) {
    assert_eq!(from, desk);
    assert_eq!(frame.id.node, from);
    assert_eq!(frame.to, ADA);
    assert_eq!(frame.message["attempt"], attempt);
    assert_eq!(frame.message["ticket"]["number"], number);
    assert!(ada.hear(from, frame).is_empty());
}

pub struct Road {
    desks: BTreeMap<NodeId, Live>,
}

impl Road {
    pub fn start(first: (NodeId, &Endpoint), other: (NodeId, &Endpoint)) -> Self {
        let mut road = Self {
            desks: BTreeMap::new(),
        };
        for (id, desk) in [first, other] {
            road.start_desk(id, desk);
        }
        road
    }

    pub fn start_desk(&mut self, id: NodeId, desk: &Endpoint) {
        assert!(!self.desks.contains_key(&id));
        self.desks.insert(id, desk.start());
    }

    pub fn stop_desk(&mut self, id: NodeId) {
        self.desks.remove(&id).unwrap().stop();
    }

    pub fn wake(&mut self, id: NodeId) {
        let letters = self.desks.get_mut(&id).unwrap().wake();
        assert!(self.drain(id, letters, Until::Empty).is_empty());
    }

    pub fn submit(&mut self, ada: &mut Live, order: Value) -> Vec<Frame> {
        let [request] = ada
            .input(|observed_at| Service::Prompt {
                observed_at,
                value: order,
            })
            .try_into()
            .expect("one order");
        assert_eq!(request.to, ZERO);
        self.deliver(ADA, request)
    }

    pub fn deliver(&mut self, from: NodeId, frame: Frame) -> Vec<Frame> {
        self.desks.get_mut(&frame.to).unwrap().hear(from, frame)
    }

    // Deliver even self-mail. Drop letters to the absent voter; none
    // can carry an old order into a later life. Keep Ada's replies.
    pub fn drain(&mut self, sender: NodeId, letters: Vec<Frame>, until: Until) -> Vec<Letter> {
        let mut bag: VecDeque<_> = letters.into_iter().map(|f| (sender, f)).collect();
        let mut replies = vec![];
        let mut turns = 0;
        while let Some((from, frame)) = bag.pop_front() {
            let to = frame.to;
            if to == ADA {
                replies.push((from, frame));
                if matches!(until, Until::Reply) {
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

    pub fn ask(&mut self, ada: &mut Live, value: Value) -> Letter {
        let question = ada.input(|observed_at| Service::Prompt { observed_at, value });
        let [answer] = self
            .drain(ADA, question, Until::Empty)
            .try_into()
            .expect("one reply");
        answer
    }

    pub fn offer(&mut self, ada: &mut Live, desk: NodeId) -> Letter {
        let order = json!({"name":{"customer":"Ada","order":2},"work":"rush"});
        self.ask(ada, json!({"offer":order,"at":desk}))
    }

    pub fn stop(self) {
        for desk in self.desks.into_values() {
            desk.stop();
        }
    }
}
