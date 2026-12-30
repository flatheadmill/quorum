//! Score the actual pipe through EOF, not the sender's account of it.
//! One process per life. Only the parent has the complete bench run.
use quorum::{
    Desire, Incarnation, InputId, NodeId, Result,
    projection::Tape,
    release::{self, EffectId, Frame},
    scenarios,
    tape::{self, NodeSpec},
    time::{Event, Input, LocalTime},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    cell::Cell,
    fs,
    io::{self, Write},
    path::Path,
    process::{Command, Stdio},
};

const RUN: &str = "two-notebooks";
const ZERO: NodeId = NodeId(0);
const ONE: NodeId = NodeId(1);
const ADA: NodeId = NodeId(3);
const BOB: NodeId = NodeId(5);

#[derive(Serialize, Deserialize)]
enum Fault {
    Barrier,
    Eager,
    Flush,
}

#[derive(Serialize, Deserialize)]
struct Cut {
    input: InputId,
    index: usize,
    fault: Fault,
}

#[derive(Serialize, Deserialize)]
struct Script {
    spec: NodeSpec,
    calls: Vec<tape::Event>,
    cut: Option<Cut>,
    lookup: Option<NodeId>,
}

// A deliberately untrustworthy second writer. Take the next letter
// from the actual closed answer, not the parent's expected frames.
fn leak(path: &Path, id: &EffectId) {
    let rows = tape::decode(&fs::read(path).unwrap()).unwrap();
    let row = rows
        .iter()
        .find(|r| {
            r.what == "desire"
                && r.fields["parent_input_id"] == id.input_id.0
                && r.fields["index"] == id.index + 1
        })
        .unwrap();
    let Desire::Send { to, message } = row.desire().unwrap() else {
        panic!("expected send")
    };
    let mut pipe = io::stderr().lock();
    let frame = Frame {
        id: EffectId {
            index: id.index + 1,
            ..id.clone()
        },
        to,
        message,
    };
    serde_json::to_writer(&mut pipe, &frame).unwrap();
    writeln!(pipe).unwrap();
    pipe.flush().unwrap();
}

fn name(node: NodeId) -> Value {
    let who = match node {
        ADA => "Ada",
        BOB => "Bob",
        _ => panic!("not a customer"),
    };
    json!({"customer":who,"order":1})
}
fn ticket(node: NodeId, number: u64) -> Value {
    json!({"number":number,"order":{"name":name(node),"work":"regular"}})
}

// Report an outlet error after the whole frame has entered the pipe.
struct Pipe<'a>(&'a Cell<bool>);
impl Write for Pipe<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        io::stderr().write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        io::stderr().flush()?;
        if self.0.get() {
            return Err(io::Error::other("test flush failure"));
        }
        Ok(())
    }
}

fn child() -> Result<()> {
    let Script {
        spec,
        calls,
        cut,
        lookup,
    } = serde_json::from_reader(io::stdin()).unwrap();
    let path = Path::new("local");
    let mut calls = calls
        .iter()
        .map(tape::Event::timed_input)
        .collect::<Result<Vec<_>>>()?;
    if let Some(customer) = lookup {
        // No old dispatches or letters in the replacement's script.
        assert!(calls.is_empty());
        // Fresh scripted names, well above either opening.
        let start = 1001;
        for (i, event) in [
            Event::Start,
            Event::Message {
                from: customer,
                payload: json!({"attempt":8,"lookup":name(customer),"via":customer}),
            },
        ]
        .into_iter()
        .enumerate()
        {
            calls.push(Input {
                input_id: InputId(start + i as u64),
                to: spec.node,
                observed_at: LocalTime(i as u64),
                event,
            });
        }
    } else {
        release::create(path, RUN, &spec)?;
    }
    let mut barriers = Vec::new();
    let fail_flush = Cell::new(false);
    let result = release::run(path, RUN, &spec, &calls, Pipe(&fail_flush), |id, effect| {
        barriers.push((id.clone(), effect.clone()));
        if let Some(cut) = &cut
            && (id.input_id, id.index) == (cut.input, cut.index)
        {
            if matches!(cut.fault, Fault::Flush) {
                assert!(matches!(effect, Desire::Send { .. }));
                fail_flush.set(true);
                return Ok(());
            }
            if matches!(cut.fault, Fault::Eager) {
                assert!(matches!(effect, Desire::Save { .. }));
                leak(path, id);
            }
            return Err(io::Error::other("test barrier failure"));
        }
        Ok(())
    });
    // Did each Save and Send reach its own gate, even when several
    // letters left in response to the same input? Check this life only.
    let rows = tape::decode(&fs::read(path).unwrap())?;
    let life = Incarnation(u64::from(lookup.is_some()));
    let mut seen = barriers.iter();
    for row in rows.iter().filter(|r| {
        r.what == "attempt"
            && r.fields["incarnation"] == life.0
            && matches!(r.why.as_str(), "save" | "send")
    }) {
        let id = EffectId {
            run: RUN.into(),
            node: spec.node,
            incarnation: life,
            input_id: row.get("parent_input_id")?,
            index: row.get("index")?,
        };
        assert_eq!(seen.next(), Some(&(id, row.desire()?)));
    }
    assert!(seen.next().is_none());
    if cut.is_some() {
        let error = result.unwrap_err();
        let why = if fail_flush.get() {
            "test flush failure"
        } else {
            "test barrier failure"
        };
        assert!(error.contains(why), "{error}");
        std::process::exit(17);
    }
    result
}

// libtest writes progress on stdout. Keep stderr exclusively for
// transport. wait_with_output drains the pipe while the child runs.
fn life(
    dir: &Path,
    spec: &NodeSpec,
    calls: &[tape::Event],
    cut: Option<Cut>,
    lookup: Option<NodeId>,
) -> Vec<Frame> {
    let mut process = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "release_at_the_pipe", "--nocapture"])
        .current_dir(dir)
        .env("QUORUM_RELEASE_CHILD", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let code = if cut.is_some() { 17 } else { 0 };
    let script = Script {
        spec: spec.clone(),
        calls: calls.to_vec(),
        cut,
        lookup,
    };
    serde_json::to_writer(process.stdin.take().unwrap(), &script).unwrap();
    let output = process.wait_with_output().unwrap();
    let pipe = String::from_utf8(output.stderr).unwrap();
    assert_eq!(
        output.status.code(),
        Some(code),
        "{pipe} {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(pipe.is_empty() || pipe.ends_with('\n'));
    pipe.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

struct Opening {
    spec: NodeSpec,
    calls: Vec<tape::Event>,
    letters: Vec<Frame>,
}
impl Opening {
    fn from(t: &Tape, node: NodeId) -> Self {
        let spec = t
            .projection
            .header
            .as_ref()
            .unwrap()
            .nodes
            .iter()
            .find(|s| s.node == node)
            .unwrap()
            .clone();
        let calls: Vec<_> = t
            .rows
            .iter()
            .filter(|r| r.what == "dispatch" && r.fields["to"] == node.0)
            .cloned()
            .collect();
        let mut letters = vec![];
        for call in &calls {
            let input: InputId = call.get("input_id").unwrap();
            let answer = &t.projection.answers[&input];
            for (index, (_, effect)) in answer.desires.iter().enumerate() {
                if let Desire::Send { to, message } = effect {
                    letters.push(Frame {
                        id: EffectId {
                            run: RUN.into(),
                            node,
                            incarnation: Incarnation(0),
                            input_id: input,
                            index,
                        },
                        to: *to,
                        message: message.clone(),
                    });
                }
            }
        }
        Opening {
            spec,
            calls,
            letters,
        }
    }
}

fn point(f: &Frame) -> (InputId, usize) {
    (f.id.input_id, f.id.index)
}

fn exercise(root: &Path, o: &Opening, at: Option<Cut>) -> Vec<u8> {
    fs::create_dir(root).unwrap();
    let mut expected = o.letters.as_slice();
    if let Some(cut) = &at {
        let stop = expected.partition_point(|f| point(f) < (cut.input, cut.index));
        expected = &expected[..stop + usize::from(!matches!(cut.fault, Fault::Barrier))];
    }
    let open = at.as_ref().map(|cut| EffectId {
        run: RUN.into(),
        node: o.spec.node,
        incarnation: Incarnation(0),
        input_id: cut.input,
        index: cut.index,
    });
    let wire = life(root, &o.spec, &o.calls, at, None);
    assert_eq!(wire, expected, "{}", root.display());
    let bytes = fs::read(root.join("local")).unwrap();
    let report = release::check(&bytes).unwrap();
    assert_eq!(report.uncertified_answers, 0);
    assert_eq!(report.open_attempts, open.as_slice());
    if let Some(effect) = open {
        assert_eq!(report.high_water, Some(effect.input_id));
    }
    bytes
}

fn reopen(dir: &Path, spec: &NodeSpec, customer: NodeId, known: bool) {
    let path = dir.join("local");
    let prior = release::check(&fs::read(&path).unwrap()).unwrap();
    let wire = life(dir, spec, &[], None, Some(customer));
    assert_eq!(wire.len(), 1);
    let f = &wire[0];
    assert_eq!(
        f.id,
        EffectId {
            run: RUN.into(),
            node: spec.node,
            incarnation: Incarnation(1),
            input_id: InputId(1002),
            index: 0,
        }
    );
    assert_eq!(f.to, customer);
    let expected = if known {
        json!({"attempt":8,"ticket":ticket(customer,2)})
    } else {
        json!({"attempt":8,"unknown":name(customer)})
    };
    assert_eq!(f.message, expected);
    let now = release::check(&fs::read(path).unwrap()).unwrap();
    assert_eq!(now.open_attempts, prior.open_attempts);
}

fn customers(root: &Path, t: &Tape, first: NodeId, second: NodeId) {
    let o = Opening::from(t, ZERO);
    let replies: Vec<_> = o
        .letters
        .iter()
        .filter(|f| f.to == ADA || f.to == BOB)
        .collect();
    assert_eq!(replies.len(), 2);
    for (n, &who) in [first, second].iter().enumerate() {
        assert_eq!(replies[n].to, who);
        assert_eq!(
            replies[n].message,
            json!({"attempt":7,"ticket":ticket(who,n as u64+1)})
        );
        assert_eq!(point(replies[n]).1, 2);
    }
    let (input, index) = point(replies[1]);
    assert_ne!(point(replies[0]).0, input);
    exercise(&root.join("both"), &o, None);
    // The first letter in a broadcast doesn't pay for the second.
    let pair = o
        .letters
        .windows(2)
        .find(|p| p[0].id.input_id == p[1].id.input_id && p[0].to != p[1].to)
        .unwrap();
    let (poll, second_send) = point(&pair[1]);
    exercise(
        &root.join("broadcast"),
        &o,
        Some(Cut {
            input: poll,
            index: second_send,
            fault: Fault::Barrier,
        }),
    );

    let page = |fault| Cut {
        input,
        index: index - 1,
        fault,
    };
    let honest = exercise(&root.join("page"), &o, Some(page(Fault::Barrier)));
    let eager = exercise(&root.join("eager"), &o, Some(page(Fault::Eager)));
    // Both histories pass local replay. Only the foreign writer
    // has given the pipe a second ticket.
    assert_eq!(honest, eager);
    let attempt = root.join("attempt");
    let stopped = exercise(
        &attempt,
        &o,
        Some(Cut {
            input,
            index,
            fault: Fault::Barrier,
        }),
    );
    let flush = root.join("flush");
    let escaped = exercise(
        &flush,
        &o,
        Some(Cut {
            input,
            index,
            fault: Fault::Flush,
        }),
    );
    assert_eq!(stopped, escaped);
    // Eager leaked an unattempted Send. The flush failure left an
    // attempt for exactly the frame in the pipe, with no result.
    let reply = &replies[1].id;
    assert!(
        !release::check(&eager)
            .unwrap()
            .open_attempts
            .contains(reply)
    );
    assert_eq!(
        release::check(&escaped).unwrap().open_attempts,
        std::slice::from_ref(reply)
    );
    reopen(&attempt, &o.spec, second, true);
    reopen(&flush, &o.spec, second, true);
    assert_eq!(
        fs::read(attempt.join("local")).unwrap(),
        fs::read(flush.join("local")).unwrap()
    );
    reopen(&root.join("page"), &o.spec, second, true);

    // Stop the recorded history between Commit and Save. This is
    // a prefix control, not an interrupted physical write.
    let rows = tape::decode(&honest).unwrap();
    let (page, prior) = rows.split_last().unwrap();
    assert_eq!(page.what, "attempt");
    assert_eq!(page.why, "save");
    assert_eq!(page.fields["parent_input_id"], input.0);
    let Desire::Save { record } = &t.projection.answers[&input].desires[index - 1].1 else {
        panic!("no page")
    };
    assert_eq!(record["published"]["ticket"], ticket(second, 2));
    assert_eq!(&page.fields["record"], record);
    let prefix = tape::encode(prior);
    let mut saves = release::check(&prefix).unwrap().saves;
    saves.push(record.clone());
    assert_eq!(release::check(&honest).unwrap().saves, saves);
    let before = root.join("before");
    fs::create_dir(&before).unwrap();
    fs::write(before.join("local"), prefix).unwrap();
    reopen(&before, &o.spec, second, false);
}

fn follower(root: &Path, t: &Tape, protocol: &str) {
    let mut o = Opening::from(t, ONE);
    let replies: Vec<_> = o
        .letters
        .iter()
        .filter(|f| {
            let m = &f.message;
            if protocol == "raft" {
                m["type"] == "append_entries_response"
                    && m["success"] == true
                    && m["match_index"] == 2
            } else {
                m["type"] == "accepted"
            }
        })
        .take(2)
        .collect();
    assert_eq!(replies.len(), 2);
    let (a, i) = point(replies[0]);
    let (b, j) = point(replies[1]);
    assert_ne!(a, b);
    if protocol == "raft" {
        assert_eq!(replies[0].message, replies[1].message);
        assert_eq!((i, j), (1, 0));
        assert_eq!(
            t.projection.timed_inputs[&a].event,
            t.projection.timed_inputs[&b].event
        );
    } else {
        assert_eq!((i, j), (1, 1));
        assert_eq!(replies[0].message["value"]["name"], name(ADA));
        assert_eq!(replies[1].message["value"]["name"], name(BOB));
    }
    let (input, index) = if protocol == "raft" { (a, i) } else { (b, j) };
    assert!(matches!(
        t.projection.answers[&input].desires[index - 1].1,
        Desire::Save { .. }
    ));
    // Later heartbeats can earn this very same Raft reply again.
    // Stop after the two appends, not at the end of the film.
    o.calls
        .retain(|r| r.fields["input_id"].as_u64().unwrap() <= b.0);
    o.letters.retain(|f| point(f).0 <= b);
    exercise(&root.join("follow"), &o, None);
    exercise(
        &root.join("vote"),
        &o,
        Some(Cut {
            input,
            index: index - 1,
            fault: Fault::Barrier,
        }),
    );
    exercise(
        &root.join("reply"),
        &o,
        Some(Cut {
            input: b,
            index: j,
            fault: Fault::Barrier,
        }),
    );
}

#[test]
fn release_at_the_pipe() -> Result<()> {
    if std::env::var_os("QUORUM_RELEASE_CHILD").is_some() {
        return child();
    }
    let base = std::env::temp_dir().join(format!(
        "quorum-release-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&base).unwrap();
    for protocol in ["raft", "paxos"] {
        for (label, first, second) in [("ada", ADA, BOB), ("bob", BOB, ADA)] {
            let name = format!("two-notebooks-{protocol}-{label}-first");
            let s = scenarios::capture(&name, Box::new(io::sink()))?;
            let t = Tape::read(&tape::encode(s.rows()))?;
            let root = base.join(name);
            fs::create_dir(&root).unwrap();
            customers(&root, &t, first, second);
            if first == ADA {
                follower(&root, &t, protocol);
            }
        }
    }
    fs::remove_dir_all(base).unwrap();
    Ok(())
}
