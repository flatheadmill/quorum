use crate::live::{Cut, Endpoint as Desk, ONE, ZERO, endpoints};
use quorum::{
    NodeId,
    release::{Frame, Service},
    time::LocalTime,
};
use std::path::Path;

pub fn desks(dir: &Path, protocol: &'static str) -> [Desk; 2] {
    endpoints(
        dir,
        protocol,
        &format!("two-notebooks-{protocol}-ada-first"),
        [ZERO, ONE],
    )
}

// Take one whole letter. The road withholds the others, including
// announcements, self mail and letters for Two.
pub fn take(letters: Vec<Frame>, to: NodeId, kind: &str) -> Frame {
    let mut matches = letters
        .into_iter()
        .filter(|f| f.to == to && f.message["type"] == kind);
    let f = matches.next().unwrap();
    assert!(matches.next().is_none());
    f
}

impl Desk {
    pub fn first_question(&self, kind: &str) -> Frame {
        let sent = self.interrupt(
            |due| Service::Time(due.unwrap()),
            |to, message| to == ONE && message["type"] == kind,
            Cut::InFlush,
        );
        take(sent, ONE, kind)
    }

    pub fn stop_before_reply(&self, frame: Frame) {
        let sent = self.interrupt(
            |_| Service::Received {
                peer: ZERO,
                observed_at: LocalTime(1),
                frame,
            },
            |to, _| to == ZERO,
            Cut::BeforeHandoff,
        );
        assert!(sent.is_empty());
    }
}
