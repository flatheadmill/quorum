//! Two real local accounts,
//! scripted inputs. Compare files 0 and 1, then peek at stubs.json:
//! the fixture knows which frames it fed to Zero. The journals don't.
//!
//! A and B reply to two distinct but identical Appends. B has no result.
//! C is a fresh life's reply to Zero's next pulse, after Bob's page.
//! Try matching short/ before looking at late-AC/. Without copies every
//! match in short/ needs B, yet short/ is also a prefix of late-AC/,
//! where B never went out. A successful match doesn't certify the cut.
//!
//! In fence/, Zero hears both replies *before* its first such pulse.
//! One records that pulse. Thus no suffix of either file can supply an
//! earlier reply. No copies, no invention: B left, but which receipt?
use quorum::{
    Desire, Incarnation, InputId, NodeId, Result,
    release::{self, EffectId, Frame},
    scenarios, tape,
    time::{Event, Input, LocalTime},
};
use std::{
    cell::Cell,
    fs,
    io::{self, BufRead, BufReader, Write},
    path::Path,
};

const RUN: &str = "open-letter";
const ZERO: NodeId = NodeId(0);
const ONE: NodeId = NodeId(1);

#[derive(Copy, Clone, PartialEq)]
enum Stop {
    Barrier,
    Flush,
}

#[derive(Copy, Clone, PartialEq)]
enum Road {
    Early,  // Stop before the pulse.
    Delay,  // Hold the pulse.
    Reopen, // The pulse reaches a new life.
    Fence,  // Both replies reach Zero first, then the pulse reaches One.
}

struct Outlet<'a>(io::PipeWriter, &'a Cell<bool>);
impl Write for Outlet<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()?;
        if self.1.get() {
            return Err(io::Error::other("after handoff"));
        }
        Ok(())
    }
}

fn life(
    path: &Path,
    spec: &tape::NodeSpec,
    calls: &[Input],
    stop: Option<Stop>,
) -> Result<Vec<Frame>> {
    let (sink, out) = io::pipe().unwrap();
    let reader = std::thread::spawn(move || {
        BufReader::new(sink)
            .lines()
            .map(|s| serde_json::from_str(&s.unwrap()).unwrap())
            .collect::<Vec<Frame>>()
    });
    let fail = Cell::new(false);
    let result = release::run(path, RUN, spec, calls, Outlet(out, &fail), |id, effect| {
        if let Some(stop) = stop
            && id.input_id == InputId(34)
        {
            assert_eq!(id.index, 0);
            assert!(matches!(effect, Desire::Send { to: ZERO, .. }));
            if stop == Stop::Barrier {
                return Err(io::Error::other("before handoff"));
            }
            fail.set(true);
        }
        Ok(())
    });
    let wire = reader.join().unwrap();
    match stop {
        Some(Stop::Barrier) => assert!(result.unwrap_err().contains("before handoff")),
        Some(Stop::Flush) => assert!(result.unwrap_err().contains("after handoff")),
        None => result?,
    }
    Ok(wire)
}

fn frame(wire: &[Frame], parent: u64, to: NodeId) -> &Frame {
    let mut it = wire
        .iter()
        .filter(|f| f.id.input_id == InputId(parent) && f.to == to);
    let f = it.next().unwrap();
    assert!(it.next().is_none());
    f
}

fn deliver(input: &mut Input, letter: &Frame) {
    assert_eq!(input.to, letter.to);
    let Event::Message { from, payload } = &mut input.event else {
        panic!()
    };
    assert_eq!(*from, letter.id.node);
    assert_eq!(*payload, letter.message);
    *payload = letter.message.clone();
}

struct Opening {
    zero: tape::NodeSpec,
    one: tape::NodeSpec,
    calls: Vec<Input>,
}

impl Opening {
    fn new(film: &str) -> Result<Self> {
        let sim = scenarios::capture(film, Box::new(io::sink()))?;
        let specs: Vec<tape::NodeSpec> = sim.rows()[0].get("nodes")?;
        let spec = |node| specs.iter().find(|s| s.node == node).unwrap().clone();
        let calls = sim
            .rows()
            .iter()
            .filter(|r| r.what == "dispatch")
            .map(tape::Event::timed_input)
            .collect::<Result<_>>()?;
        Ok(Self {
            zero: spec(ZERO),
            one: spec(ONE),
            calls,
        })
    }

    fn script(&self, desk: NodeId, through: u64) -> Vec<Input> {
        self.calls
            .iter()
            .filter(|i| i.to == desk && i.input_id.0 <= through)
            .cloned()
            .collect()
    }

    fn reopen(&self, one: &Path, wire: &mut Vec<Frame>, sent: &[Frame]) -> Result<()> {
        let pulse = frame(sent, 42, ONE);
        assert!(
            !sent
                .iter()
                .any(|f| f.to == ONE && f.id.input_id.0 < 42 && f.message == pulse.message)
        );
        let mut echo = self.script(ONE, 43).pop().unwrap();
        deliver(&mut echo, pulse);
        let start = Input {
            input_id: InputId(41),
            to: ONE,
            observed_at: LocalTime(31),
            event: Event::Start,
        };
        wire.extend(life(one, &self.one, &[start, echo], None)?);
        let c = frame(wire, 43, ZERO);
        assert_eq!(c.id.incarnation, Incarnation(1));
        assert_eq!(c.message, frame(wire, 30, ZERO).message);
        Ok(())
    }

    fn film(&self, dir: &Path, stop: Stop, sources: &[u64], road: Road) -> Result<[Vec<u8>; 2]> {
        fs::create_dir(dir).unwrap();
        let (zero, one) = (dir.join("0"), dir.join("1"));
        release::create(&one, RUN, &self.one)?;
        let mut wire = life(&one, &self.one, &self.script(ONE, 34), Some(stop))?;
        let old = fs::read(&one).unwrap();
        let b = EffectId {
            run: RUN.into(),
            node: ONE,
            incarnation: Incarnation(0),
            input_id: InputId(34),
            index: 0,
        };
        assert_eq!(
            release::check(&old)?.open_attempts,
            std::slice::from_ref(&b)
        );
        assert_eq!(wire.iter().any(|f| f.id == b), stop == Stop::Flush);

        // On the late road, let Zero send its next pulse before hearing
        // a second success. No dispatch at 39. Replay the exact same
        // prefix later with the second receipt at 45.
        let (arrivals, through): (&[u64], _) = match (road, sources.len()) {
            (Road::Early, 1) => (&[36], 36),
            (Road::Early, 2) => (&[36, 39], 39),
            (Road::Fence, 2) => (&[36, 39], 42),
            (Road::Delay | Road::Reopen, 2) => (&[36, 45], 45),
            _ => unreachable!(),
        };
        let mut calls = self.script(ZERO, through);
        if through == 45 {
            calls.retain(|i| i.input_id.0 != 39);
        }
        let mut deliveries = vec![];
        let mut stubs = vec![];
        let mut prefix = vec![];
        for (&index, &source) in arrivals.iter().zip(sources) {
            if road == Road::Reopen && index == 45 {
                let path = dir.join("through-pulse");
                release::create(&path, RUN, &self.zero)?;
                let sent = life(&path, &self.zero, &calls[..calls.len() - 1], None)?;
                prefix = fs::read(path).unwrap();
                self.reopen(&one, &mut wire, &sent)?;
            }
            let f = frame(&wire, source, ZERO);
            let input = calls.iter_mut().find(|i| i.input_id.0 == index).unwrap();
            deliver(input, f);
            deliveries.push((input.input_id, f.clone()));
            stubs.push((input.input_id, f.id.clone()));
        }
        release::create(&zero, RUN, &self.zero)?;
        let sent = life(&zero, &self.zero, &calls, None)?;
        if road == Road::Fence {
            self.reopen(&one, &mut wire, &sent)?;
        }
        assert_eq!(frame(&sent, 36, NodeId(5)).message["ticket"]["number"], 2);
        let pair = [fs::read(zero).unwrap(), fs::read(one).unwrap()];
        assert!(pair[0].starts_with(&prefix));
        assert!(pair[1].starts_with(&old));
        release::check(&pair[0])?;
        let received = receive(
            &dir.join("received"),
            &self.zero,
            &calls,
            ONE,
            &deliveries,
            &pair[0],
        )?;
        assert_eq!(release::check(&pair[1])?.open_attempts, [b]);
        corroborate(&pair[1], &received)?;
        fs::write(dir.join("stubs.json"), serde_json::to_vec(&stubs).unwrap()).unwrap();
        Ok(pair)
    }
}

pub fn play(dir: &Path) -> Result<()> {
    use Road::*;
    use Stop::*;
    let opening = Opening::new("two-notebooks-raft-ada-first")?;
    let film =
        |name: &str, stop, from: &[u64], road| opening.film(&dir.join(name), stop, from, road);
    assert!(film("A", Barrier, &[30], Early)? == film("B", Flush, &[34], Early)?);
    println!("At 36: A or B. Same files, including Bob's page.");
    let ab = film("AB", Flush, &[30, 34], Early)?;
    restart_before_b(&opening, dir, &ab)?;
    assert!(ab == film("BA", Flush, &[34, 30], Early)?);
    let aa = film("AA", Barrier, &[30, 30], Early)?;
    assert!(ab == aa);
    let cut = |bytes: &[u8], n| {
        bytes
            .split_inclusive(|&b| b == 10)
            .take(n)
            .flatten()
            .copied()
            .collect::<Vec<_>>()
    };
    let before = cut(&ab[0], 124);
    let dispatch = cut(&ab[1], 64);
    five_trips(&cut(&ab[0], 125), &dispatch)?;
    assert_eq!(release::check(&dispatch)?.uncertified_answers, 1);
    assert_eq!(release::check(&before)?.uncertified_answers, 0);
    assert_eq!(release::check(&cut(&ab[0], 125))?.uncertified_answers, 1);
    println!("At 36/39: AB or BA. Permit a copy and AA fits too.");
    let short = film("short", Flush, &[30, 34], Delay)?;
    let ac = film("late-AC", Barrier, &[30, 43], Reopen)?;
    assert!(short[0] == ac[0]);
    assert!(short[1].len() < ac[1].len() && ac[1].starts_with(&short[1]));
    println!("At 36/45: short/ needs B if complete. It is also a prefix of late-AC/.");
    assert!(ac == film("late-AB", Flush, &[30, 34], Reopen)?);
    // B escaped but never reached Zero. Even the origin names
    // observed on the receiving side are identical to late-AC.
    assert!(ac == film("held-B", Flush, &[30, 43], Reopen)?);
    let stubs = |name: &str| fs::read(dir.join(name).join("stubs.json")).unwrap();
    assert_eq!(stubs("late-AC"), stubs("held-B"));
    assert_ne!(stubs("late-AB"), stubs("held-B"));
    let received = |name: &str| fs::read(dir.join(name).join("received")).unwrap();
    assert_eq!(received("late-AC"), received("held-B"));
    assert_ne!(received("late-AB"), received("held-B"));
    assert_ne!(received("AB"), received("BA"));
    assert_ne!(received("AB"), received("AA"));
    // An open attempt is a perfectly good name to steal. Dress C
    // as B on the road where B never reached the pipe.
    let mut lie = tape::decode(&received("late-AC"))?;
    let b = &release::check(&ac[1])?.open_attempts[0];
    let last = lie
        .iter_mut()
        .find(|r| r.what == "dispatch" && r.fields["input_id"] == 45)
        .unwrap();
    assert_eq!(last.get::<EffectId>("origin")?.input_id, InputId(43));
    last.fields["origin"] = serde_json::json!(b);
    let edited = tape::encode(&lie);
    release::check(&edited)?;
    corroborate(&ac[1], &edited)?;
    assert_eq!(edited, received("late-AB"));
    println!("At 36/45: AB or AC. No copies, same files even after One reopens.");
    let fence = film("fence", Flush, &[30, 34], Fence)?;
    assert!(fence == film("fence-BA", Flush, &[34, 30], Fence)?);
    assert!(fence == film("fence-AA", Barrier, &[30, 30], Fence)?);
    // No copies in either of these executions. They first disagree
    // at Zero's fifth receipt. One's entire journal is unchanged.
    assert_eq!(before, cut(&ac[0], 124));
    assert_ne!(cut(&fence[0], 125), cut(&ac[0], 125));
    deal(dir, &fence)?;
    for (name, pair, visible, omit) in [
        ("short", &short, (4, 8), true),
        ("late", &ac, (8, 24), true),
        ("early", &fence, (4, 24), false),
    ] {
        println!("{name}");
        let reading = super::post::read(pair)?;
        assert_eq!(reading.visible, visible);
        assert_eq!(reading.without, Some((omit, true)));
    }
    for (z, o, omit) in [(125, 70, true), (124, 71, true), (125, 71, false)] {
        println!("Zero through line {z}, One through line {o}");
        let reading = super::post::read(&[cut(&fence[0], z), cut(&fence[1], o)])?;
        assert_eq!(reading.without, Some((omit, true)));
        if o == 71 {
            assert_eq!(reading.visible, (0, 0));
        }
    }
    assert!(fence[0].starts_with(&ab[0]) && fence[1] == ac[1]);
    println!("At 36/39 with One's same file: both predate the pulse. No copies forces B.");
    Ok(())
}

// Stop the first life just after A. The next Append still arrives
// as input 34. Can Zero tell that One restarted between the letters?
fn restart_before_b(opening: &Opening, dir: &Path, ab: &[Vec<u8>; 2]) -> Result<()> {
    let path = dir.join("restart");
    fs::create_dir(&path).unwrap();
    let one = path.join("1");
    release::create(&one, RUN, &opening.one)?;
    let mut wire = life(&one, &opening.one, &opening.script(ONE, 30), None)?;
    let prefix = fs::read(&one).unwrap();
    assert_eq!(prefix.iter().filter(|&&b| b == b'\n').count(), 63);
    assert!(ab[1].starts_with(&prefix));
    let start = Input {
        input_id: InputId(31),
        to: ONE,
        observed_at: LocalTime(29),
        event: Event::Start,
    };
    let append = opening.script(ONE, 34).pop().unwrap();
    wire.extend(life(&one, &opening.one, &[start, append], None)?);
    let a = frame(&wire, 30, ZERO);
    let b = frame(&wire, 34, ZERO);
    assert_eq!(a.message, b.message);
    assert_eq!((b.id.incarnation, b.id.index), (Incarnation(1), 1));
    let mut calls = opening.script(ZERO, 39);
    for (id, f) in [(36, a), (39, b)] {
        deliver(
            calls
                .iter_mut()
                .find(|i| i.input_id == InputId(id))
                .unwrap(),
            f,
        );
    }
    let zero = path.join("0");
    release::create(&zero, RUN, &opening.zero)?;
    life(&zero, &opening.zero, &calls, None)?;
    assert_eq!(fs::read(&zero).unwrap(), ab[0]);
    release::check(&fs::read(&one).unwrap())?;
    println!(
        "One agrees through line 63. Zero agrees throughout. The second letter now comes from life {}, input {}, effect {}.",
        b.id.incarnation.0, b.id.input_id.0, b.id.index
    );
    Ok(())
}

// This part of the puzzle belongs to a Raft reader, not the post office.
// Check the premises of the five round trips on the actual torn-off pages.
fn five_trips(zero: &[u8], one: &[u8]) -> Result<()> {
    let z = tape::decode(zero)?;
    let o = tape::decode(one)?;
    for (rows, peer, requests, replies) in [
        (
            &z,
            ONE,
            vec![39, 60, 75, 86, 95],
            vec![45, 64, 99, 112, 125],
        ),
        (&o, ZERO, vec![25, 34, 46, 55, 64], vec![32, 44, 53, 62]),
    ] {
        let mut appends = vec![];
        let mut answers = vec![];
        for (i, row) in rows.iter().enumerate() {
            let sending = row.what == "attempt" && row.why == "send" && row.fields["to"] == peer.0;
            let hearing =
                row.what == "dispatch" && row.why == "message" && row.fields["from"] == peer.0;
            if !sending && !hearing {
                continue;
            }
            match row.fields["message"]["type"].as_str() {
                Some("append_entries") => {
                    assert_eq!(peer == ONE, sending);
                    appends.push(i + 1);
                }
                Some("append_entries_response") => {
                    assert_eq!(peer == ZERO, sending);
                    answers.push(i + 1);
                }
                _ => {}
            }
        }
        assert_eq!(appends, requests);
        assert_eq!(answers, replies);
    }
    Ok(())
}

// Keep the deal separate from the answer key. The original files must
// retain their input ids for replay. Here even the clocks are off limits.
fn deal(dir: &Path, pair: &[Vec<u8>; 2]) -> Result<()> {
    let scraps = dir.join("scraps");
    fs::create_dir(&scraps).unwrap();
    for (lane, end) in [(0, 125), (1, 71)] {
        let mut page = String::new();
        for (i, row) in tape::decode(&pair[lane])?.iter().take(end).enumerate() {
            let action = match (row.what.as_str(), row.why.as_str()) {
                ("attempt", "send") if row.fields["to"] == 1 - lane => "tried",
                ("dispatch", "message") if row.fields["from"] == 1 - lane => "heard",
                _ => continue,
            };
            let body: serde_json::Value = row.get("message")?;
            page.push_str(&format!("{} {action} {body}\n", i + 1));
        }
        fs::write(scraps.join(lane.to_string()), page).unwrap();
    }
    println!("Scraps: {}", scraps.display());
    Ok(())
}

// Run another copy of the receiver. Only its disputed inputs come
// through the transport. The script supplies local names and times,
// never a message body alongside the frame.
fn receive(
    path: &Path,
    spec: &tape::NodeSpec,
    calls: &[Input],
    peer: NodeId,
    deliveries: &[(InputId, Frame)],
    scripted: &[u8],
) -> Result<Vec<u8>> {
    use release::Turn;
    let turns: Vec<_> = calls
        .iter()
        .map(
            |call| match deliveries.iter().find(|(id, _)| *id == call.input_id) {
                Some((_, frame)) => Turn::Received {
                    input_id: call.input_id,
                    observed_at: call.observed_at,
                    peer,
                    frame: frame.clone(),
                },
                None => Turn::Scripted(call.clone()),
            },
        )
        .collect();
    release::create(path, RUN, spec)?;
    release::run_turns(path, RUN, spec, &turns, io::sink(), |_, _| Ok(()))?;
    let bytes = fs::read(path).unwrap();
    release::check(&bytes)?;
    let mut rows = tape::decode(&bytes)?;
    let mut expected = deliveries.iter();
    for row in &mut rows {
        if row.fields.get("source") == Some(&serde_json::json!("frame")) {
            let (input, frame) = expected.next().expect("extra frame");
            assert_eq!(row.get::<InputId>("input_id")?, *input);
            assert_eq!(row.get::<EffectId>("origin")?, frame.id);
            row.fields.remove("origin");
            row.fields
                .insert("source".into(), serde_json::json!("scripted"));
        }
    }
    assert!(expected.next().is_none());
    // Everything else, down to every desire and result, must agree.
    assert_eq!(tape::encode(&rows), scripted);
    Ok(bytes)
}

pub fn heartbeats(dir: &Path) -> Result<()> {
    let opening = Opening::new("two-notebooks-paxos-ada-first")?;
    let zero = dir.join("0");
    let one = dir.join("1");
    release::create(&zero, RUN, &opening.zero)?;
    let wire = life(&zero, &opening.zero, &opening.script(ZERO, 27), None)?;
    let sender = fs::read(zero).unwrap();
    release::check(&sender)?;
    let a = frame(&wire, 12, ONE);
    let b = frame(&wire, 16, ONE);
    assert_eq!(a.message["type"], "heartbeat");
    assert_eq!(a.message, b.message);
    assert_eq!(a.id.incarnation, b.id.incarnation);
    assert_ne!(a.id, b.id);

    // Follow the equal letters with a different body that elicits
    // both a Save and a reply. Check the entire subsequent drain.
    let accept = frame(&wire, 27, ONE);
    assert_eq!(accept.message["type"], "accept");
    let calls = opening.script(ONE, 31);
    release::create(&one, RUN, &opening.one)?;
    let replies = life(&one, &opening.one, &calls, None)?;
    assert_eq!(frame(&replies, 31, ZERO).message["type"], "accepted");
    let scripted = fs::read(one).unwrap();
    release::check(&scripted)?;
    let play = |name: &str, x: &Frame, y: &Frame| {
        receive(
            &dir.join(name),
            &opening.one,
            &calls,
            ZERO,
            &[
                (InputId(14), x.clone()),
                (InputId(17), y.clone()),
                (InputId(31), accept.clone()),
            ],
            &scripted,
        )
    };
    let ab = play("AB", a, b)?;
    let ba = play("BA", b, a)?;
    let aa = play("AA", a, a)?;
    for journal in [&ab, &ba, &aa] {
        corroborate(&sender, journal)?;
    }
    assert_ne!(ab, ba);
    assert_ne!(ab, aa);
    assert_ne!(ba, aa);
    Ok(())
}

// The fixture has both intact journals. Each recorded frame should
// name one Send attempt, not necessarily a result. Don't consume the
// attempt: a second receipt may be another copy of that same letter.
fn corroborate(sender: &[u8], receiver: &[u8]) -> Result<()> {
    let sent = tape::decode(sender)?;
    let mut checked = 0;
    for row in tape::decode(receiver)? {
        if row.what != "dispatch" || row.why != "message" || row.get::<String>("source")? != "frame"
        {
            continue;
        }
        let id: EffectId = row.get("origin")?;
        assert_eq!(sent[0].fields["run"], id.run);
        let mut attempts = sent.iter().filter(|s| {
            s.what == "attempt"
                && s.why == "send"
                && s.fields["node"] == id.node.0
                && s.fields["incarnation"] == id.incarnation.0
                && s.fields["parent_input_id"] == id.input_id.0
                && s.fields["index"] == id.index
        });
        let attempt = attempts.next().expect("missing named attempt");
        assert!(attempts.next().is_none());
        assert_eq!(attempt.fields["to"], row.fields["to"]);
        assert_eq!(attempt.fields["message"], row.fields["message"]);
        checked += 1;
    }
    assert!(checked > 0);
    Ok(())
}
