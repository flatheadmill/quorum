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
pub struct Endpoint {
    run: &'static str,
    spec: NodeSpec,
    path: PathBuf,
}

pub fn endpoints<const N: usize>(
    dir: &Path,
    run: &'static str,
    scenario: &str,
    ids: [NodeId; N],
) -> [Endpoint; N] {
    fs::create_dir(dir).unwrap();
    let header = scenarios::header(scenario).unwrap();
    ids.map(|node| {
        let spec = header
            .nodes
            .iter()
            .find(|s| s.node == node)
            .unwrap()
            .clone();
        let path = dir.join(node.0.to_string());
        release::create(&path, run, &spec).unwrap();
        Endpoint { run, spec, path }
    })
}

#[derive(Clone, Copy)]
pub enum Cut {
    BeforeHandoff,
    InFlush,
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

impl Endpoint {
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
    pub fn interrupt(
        &self,
        serve: impl FnOnce(Option<LocalTime>) -> Service,
        select: impl Fn(NodeId, &serde_json::Value) -> bool,
        cut: Cut,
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
            |_, effect| {
                if let Desire::Send { to, message } = effect
                    && select(*to, message)
                {
                    match cut {
                        Cut::BeforeHandoff => return Err(io::Error::other("before handoff")),
                        Cut::InFlush => out.fail_flush.set(true),
                    }
                }
                Ok(())
            },
        )
        .unwrap_err();
        let reason = match cut {
            Cut::BeforeHandoff => "before handoff",
            Cut::InFlush => "after handoff",
        };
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

    pub fn input(&mut self, service: impl FnOnce(LocalTime) -> Service) -> Vec<Frame> {
        self.now.0 += 1;
        self.turn(service(self.now))
    }

    pub fn hear(&mut self, peer: NodeId, frame: Frame) -> Vec<Frame> {
        self.input(|observed_at| Service::Received {
            peer,
            observed_at,
            frame,
        })
    }

    pub fn stop(self) {
        self.order.send(Service::Stop).unwrap();
        self.worker.join().unwrap();
    }
}

pub fn directory(name: &str) -> PathBuf {
    for n in 0u64.. {
        let path = std::env::temp_dir().join(format!("quorum-{name}-{}-{n}", std::process::id()));
        match fs::create_dir(&path) {
            Ok(()) => return path,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => panic!("creating {}: {e}", path.display()),
        }
    }
    unreachable!()
}
