//! No future input list. The receiver must finish answering while
//! the only writer is still inside flush, with its pipe open.
use quorum::{
    Desire, NodeId, Result,
    release::{self, EffectId, Frame, Service},
    scenarios, tape,
    time::LocalTime,
};
use std::{
    cell::RefCell,
    fs,
    io::{self, BufRead, BufReader, Write},
    path::Path,
    sync::mpsc::{self, Receiver, Sender},
    thread,
    time::Duration,
};

const ZERO: NodeId = NodeId(0);
const ONE: NodeId = NodeId(1);
// Suite fuse only. No conclusion about the road follows from a timeout.
const FUSE: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, PartialEq)]
enum Cut {
    Before,
    Inside,
}

struct Outlet<'a> {
    pipe: io::PipeWriter,
    target: &'a RefCell<Option<EffectId>>,
    parked: Sender<EffectId>,
    resume: Receiver<()>,
}
impl Write for Outlet<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.pipe.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.pipe.flush()?;
        if let Some(id) = self.target.take() {
            self.parked.send(id).unwrap();
            self.resume
                .recv_timeout(FUSE)
                .expect("receiver did not finish while writer was parked");
            return Err(io::Error::other("after line"));
        }
        Ok(())
    }
}

fn letter(row: &tape::Event, id: &EffectId) -> Result<Frame> {
    assert_eq!(row.what, "attempt");
    assert_eq!(row.why, "send");
    assert_eq!(row.fields["node"], id.node.0);
    assert_eq!(row.fields["incarnation"], id.incarnation.0);
    assert_eq!(row.fields["parent_input_id"], id.input_id.0);
    assert_eq!(row.fields["index"], id.index);
    Ok(Frame {
        id: id.clone(),
        to: row.get("to")?,
        message: row.get("message")?,
    })
}

fn play(dir: &Path, protocol: &str, cut: Cut) -> Result<(Vec<u8>, Vec<Frame>)> {
    fs::create_dir(dir).unwrap();
    let header = scenarios::header(&format!("two-notebooks-{protocol}-ada-first"))?;
    let desk = |node| {
        header
            .nodes
            .iter()
            .find(|s| s.node == node)
            .unwrap()
            .clone()
    };
    let (sender, receiver) = (desk(ZERO), desk(ONE));
    let (zero, one) = (dir.join("0"), dir.join("1"));
    release::create(&zero, protocol, &sender)?;
    release::create(&one, protocol, &receiver)?;
    let (kind, answer) = match protocol {
        "raft" => ("pre_vote", "pre_vote_response"),
        "paxos" => ("prepare", "promise"),
        _ => unreachable!(),
    };
    let (pipe, out) = io::pipe().unwrap();
    let (tx, road) = mpsc::channel();
    let reader = thread::spawn(move || {
        let mut all = vec![];
        let mut source = BufReader::new(pipe);
        loop {
            let mut line = String::new();
            if source.read_line(&mut line).unwrap() == 0 {
                return all;
            }
            assert!(line.ends_with("\n"), "partial frame");
            let frame: Frame = serde_json::from_str(&line).unwrap();
            all.push(frame.clone());
            tx.send(frame).unwrap();
        }
    });
    let (notify, parked) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let path = zero.clone();
    let run = protocol.to_owned();
    let writer = thread::spawn(move || {
        let target = RefCell::new(None);
        let outlet = Outlet {
            pipe: out,
            target: &target,
            parked: notify.clone(),
            resume: wait,
        };
        let mut started = false;
        release::run_live(
            &path,
            &run,
            &sender,
            LocalTime(0),
            |deadline| {
                assert!(!started, "sender continued past cut");
                started = true;
                Ok(Service::Time(deadline.expect("Start must arm the desk")))
            },
            outlet,
            |id, effect| {
                if let Desire::Send { to: ONE, message } = effect
                    && message["type"] == kind
                {
                    if cut == Cut::Before {
                        notify.send(id.clone()).unwrap();
                        return Err(io::Error::other("before line"));
                    }
                    target.replace(Some(id.clone()));
                }
                Ok(())
            },
        )
    });
    let mut expected = None;
    let mut replies = vec![];
    release::run_live(
        &one,
        protocol,
        &receiver,
        LocalTime(0),
        |_| {
            if cut == Cut::Before || expected.is_some() {
                return Ok(Service::Stop);
            }
            let id = parked.recv_timeout(FUSE).unwrap();
            loop {
                let frame = road.recv_timeout(FUSE).unwrap();
                // Earlier announcements and self-addressed letters stay off
                // the receiving desk. They still went through the outlet.
                if frame.id == id {
                    assert_eq!(frame.to, ONE);
                    assert_eq!(frame.message["type"], kind);
                    expected = Some(id);
                    return Ok(Service::Received {
                        observed_at: LocalTime(1),
                        peer: ZERO,
                        frame,
                    });
                }
            }
        },
        &mut replies,
        |_, _| Ok(()),
    )?;

    let got = fs::read(&one).unwrap();
    let account = release::check(&got)?;
    let mut pending_frame = None;
    let id = if cut == Cut::Inside {
        let id = expected.unwrap();
        assert_eq!(account.completed_answers, 2);
        let rows = tape::decode(&got)?;
        let dispatch = rows
            .iter()
            .find(|r| r.why == "message" && r.what == "dispatch")
            .unwrap();
        assert_eq!(dispatch.get::<EffectId>("origin")?, id);
        let reply: Frame = serde_json::from_slice(&replies).unwrap();
        assert_eq!(reply.to, ZERO);
        assert_eq!(reply.message["type"], answer);
        assert_eq!(reply.id.input_id, dispatch.get("input_id")?);
        let pending = fs::read(&zero).unwrap();
        assert_eq!(
            release::check(&pending)?.open_attempts,
            std::slice::from_ref(&id)
        );
        let sender_rows = tape::decode(&pending)?;
        let request = letter(sender_rows.last().unwrap(), &id)?;
        assert_eq!(request.to, ONE);
        assert_eq!(dispatch.fields["to"], request.to.0);
        assert_eq!(dispatch.fields["message"], request.message);
        let response = rows
            .iter()
            .find(|r| r.what == "attempt" && r.why == "send")
            .unwrap();
        assert_eq!(letter(response, &reply.id)?, reply);
        if protocol == "raft" {
            assert!(account.saves.is_empty());
            assert_eq!(reply.message["granted"], true);
            assert_eq!(reply.message["round"], request.message["round"]);
        } else {
            let ballot = &request.message["ballot"];
            assert_eq!(reply.message["ballot"], *ballot);
            let promise = serde_json::json!({"protocol":{"record":"promised","ballot":ballot,
                "from_slot":request.message["from_slot"]}});
            assert_eq!(account.saves, std::slice::from_ref(&promise));
            let saved = rows
                .iter()
                .find(|r| r.what == "result" && r.why == "save")
                .unwrap();
            assert_eq!(saved.fields["record"], promise);
            assert!(saved.seq < response.seq);
        }
        pending_frame = Some(request);
        assert!(!writer.is_finished());

        resume.send(()).unwrap();
        id
    } else {
        assert_eq!(account.completed_answers, 1);
        assert!(replies.is_empty());
        parked.recv_timeout(FUSE).unwrap()
    };
    let error = writer.join().unwrap().unwrap_err();
    assert!(error.contains(if cut == Cut::Before {
        "before line"
    } else {
        "after line"
    }));
    let mut wire = reader.join().unwrap(); // EOF, not a quiet interval.
    if let Some(request) = pending_frame {
        assert_eq!(wire.pop().unwrap(), request);
    }
    assert!(wire.iter().all(|f| f.id != id));
    let sent = fs::read(zero).unwrap();
    assert_eq!(release::check(&sent)?.open_attempts, [id]);
    // Start installed a timer. Wake asked for its successor, but
    // the failed Send came first. No second arm was attempted.
    let rows = tape::decode(&sent)?;
    let timer: Vec<_> = rows
        .iter()
        .filter(|r| r.why == "schedule")
        .map(|r| r.what.as_str())
        .collect();
    assert_eq!(timer, ["desire", "attempt", "result", "desire"]);
    Ok((sent, wire))
}

#[test]
fn answer_before_the_writer_returns() -> Result<()> {
    let root = std::env::temp_dir().join(format!(
        "quorum-flush-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    fs::create_dir(&root).unwrap();
    for protocol in ["raft", "paxos"] {
        let before = play(
            &root.join(format!("{protocol}-before")),
            protocol,
            Cut::Before,
        )?;
        let inside = play(
            &root.join(format!("{protocol}-inside")),
            protocol,
            Cut::Inside,
        )?;
        assert_eq!(before, inside);
        println!(
            "{protocol}: One answered inside flush. Same sender file as refusal before handoff."
        );
    }
    fs::remove_dir_all(root).unwrap();
    Ok(())
}
