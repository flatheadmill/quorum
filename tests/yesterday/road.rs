//! Each live desk waits on its own thread. The road gives one desk at a
//! time a turn. A turn ends at the NEXT request for service, not when
//! the first frame appears or the line goes quiet. A desk wakes at its
//! own deadline; receiving a letter costs one tick on its clock alone.
use quorum::{
    Desire, NodeId,
    release::{self, Frame, Service},
    scenarios,
    tape::NodeSpec,
    time::LocalTime,
};
use std::{
    cell::{Cell, RefCell},
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::mpsc::{self, Receiver, Sender},
    thread::{self, JoinHandle},
};

pub const ZERO: NodeId = NodeId(0);
pub const ONE: NodeId = NodeId(1);

#[derive(Clone)]
pub struct Desk {
    run: &'static str,
    spec: NodeSpec,
    path: PathBuf,
}

pub fn desks(dir: &Path, protocol: &'static str) -> [Desk; 2] {
    fs::create_dir(dir).unwrap();
    let header = scenarios::header(&format!("two-notebooks-{protocol}-ada-first")).unwrap();
    [ZERO, ONE].map(|node| {
        let spec = header
            .nodes
            .iter()
            .find(|s| s.node == node)
            .unwrap()
            .clone();
        let path = dir.join(node.0.to_string());
        release::create(&path, protocol, &spec).unwrap();
        Desk {
            run: protocol,
            spec,
            path,
        }
    })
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

#[derive(Default)]
struct Outlet {
    bytes: RefCell<Vec<u8>>,
    fail_flush: Cell<bool>,
}
impl Write for &Outlet {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes.borrow_mut().write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        if self.fail_flush.get() {
            return Err(io::Error::other("after handoff"));
        }
        Ok(())
    }
}

impl Outlet {
    fn take(&self) -> Vec<Frame> {
        self.bytes
            .take()
            .split_inclusive(|&b| b == b'\n')
            .map(|line| {
                assert_eq!(line.last(), Some(&b'\n'));
                serde_json::from_slice(line).unwrap()
            })
            .collect()
    }
}

impl Desk {
    pub fn start(&self) -> Live {
        let desk = self.clone();
        let (order, orders) = mpsc::channel();
        let (done, drained) = mpsc::channel();
        let worker = thread::spawn(move || {
            let out = Outlet::default();
            release::run_live(
                &desk.path,
                desk.run,
                &desk.spec,
                LocalTime(0),
                |due| {
                    done.send((due, out.take())).unwrap();
                    orders.recv().map_err(|e| e.to_string())
                },
                &out,
                |_, _| Ok(()),
            )
            .unwrap();
        });
        let (deadline, first) = drained.recv().unwrap();
        assert!(first.is_empty());
        Live {
            order,
            drained,
            worker,
            now: LocalTime(0),
            deadline,
        }
    }

    // One service only. Return the bytes that escaped even though
    // the writer didn't get to record success.
    fn interrupt(
        &self,
        serve: impl FnOnce(Option<LocalTime>) -> Service,
        reason: &str,
        mut gate: impl FnMut(&Outlet, &Desire) -> io::Result<()>,
    ) -> Vec<Frame> {
        let mut once = Some(serve);
        let out = Outlet::default();
        let error = release::run_live(
            &self.path,
            self.run,
            &self.spec,
            LocalTime(0),
            |deadline| Ok(once.take().unwrap()(deadline)),
            &out,
            |_, effect| gate(&out, effect),
        )
        .unwrap_err();
        assert!(error.contains(reason), "{error}");
        let sent = out.take();
        let report = self.check();
        assert_eq!(report.open_attempts.len(), 1);
        assert_eq!(
            sent.iter().any(|f| f.id == report.open_attempts[0]),
            out.fail_flush.get()
        );
        sent
    }

    pub fn first_question(&self, kind: &str) -> Frame {
        let sent = self.interrupt(
            |due| Service::Time(due.unwrap()),
            "after handoff",
            |out, effect| {
                if let Desire::Send { to: ONE, message } = effect
                    && message["type"] == kind
                {
                    out.fail_flush.set(true);
                }
                Ok(())
            },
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
            "before reply",
            |_, effect| match effect {
                Desire::Send { to: ZERO, .. } => Err(io::Error::other("before reply")),
                _ => Ok(()),
            },
        );
        assert!(sent.is_empty());
    }

    pub fn check(&self) -> release::Report {
        release::check(&fs::read(&self.path).unwrap()).unwrap()
    }
}

pub struct Live {
    order: Sender<Service>,
    drained: Receiver<(Option<LocalTime>, Vec<Frame>)>,
    worker: JoinHandle<()>,
    now: LocalTime,
    deadline: Option<LocalTime>,
}

impl Live {
    fn turn(&mut self, event: Service) -> Vec<Frame> {
        self.order.send(event).unwrap();
        let (due, letters) = self.drained.recv().unwrap();
        self.deadline = due;
        letters
    }

    pub fn wake(&mut self) -> Vec<Frame> {
        self.now = self.deadline.unwrap();
        self.turn(Service::Time(self.now))
    }

    pub fn hear(&mut self, peer: NodeId, frame: Frame) -> Vec<Frame> {
        self.now.0 += 1;
        self.turn(Service::Received {
            peer,
            observed_at: self.now,
            frame,
        })
    }

    pub fn stop(self) {
        self.order.send(Service::Stop).unwrap();
        self.worker.join().unwrap();
    }
}
