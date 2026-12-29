//! Resume normal service. New experiments; never a product scenario.
use quorum::{
    Context, Desire, Input, Node, NodeId, Result, Slot, paxos_account, projection::Tape,
    replacement_paxos, tape,
};
#[cfg(test)]
use quorum::{DesireId, Envelope, InputId, MessageId};
use serde_json::{Value as V, json};
use std::{env, fs, io, path::Path};
include!(concat!(env!("OUT_DIR"), "/glass.rs"));
mod chair;
mod experiment;
mod game;
use chair::{Life, promises};
use experiment::{NEW, OLD, Play, Return};

fn write(dir: Option<&Path>, file: &str, bytes: &[u8]) {
    if let Some(d) = dir {
        fs::write(d.join(file), bytes).unwrap();
    }
}

struct Room {
    tape: Tape,
    chair: Life,
    report: V,
}
impl Room {
    fn new(dir: Option<&Path>, name: &str, second: bool, schedule: Return, play: Play) -> Self {
        let tape = experiment::run(second, schedule, play).unwrap();
        Self::observe(dir, name, second, schedule, play, tape)
    }

    fn observe(
        dir: Option<&Path>,
        name: &str,
        second: bool,
        schedule: Return,
        play: Play,
        tape: Tape,
    ) -> Self {
        let data = tape::encode(&tape.rows);
        let report = paxos_account::examine(&data);
        assert!(
            report["world"]["error"].is_null(),
            "{name}: {}",
            report["world"]["error"]
        );
        let chair = Life::read(&tape, 0, 1, play == Play::Serve);
        let (_, stop) = chair.freeze();
        if play == Play::Serve {
            assert!(
                !report["obligations"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|o| o["verdict"] == "violated"),
                "{name}"
            );
        }
        let room = Self {
            tape,
            chair,
            report,
        };
        // Confirm the first instant of each certificate at the raw Save,
        // not merely the first later report or act of learning.
        for choice in room.report["choices"].as_array().unwrap() {
            let mut voters = std::collections::BTreeSet::new();
            let mut at = None;
            for (i, e) in room.tape.rows.iter().enumerate() {
                if e.what != "result" || e.why != "save" {
                    continue;
                }
                let f = &e.fields;
                let rec = &f["record"];
                if f["outcome"] == "fulfilled"
                    && rec["record"] == "accepted"
                    && ["slot", "ballot", "value"]
                        .iter()
                        .all(|key| rec[*key] == choice[*key])
                {
                    let voter = f["node"].as_i64().unwrap();
                    assert!((1..=3).contains(&voter));
                    if voters.insert(voter) {
                        let w = &choice["first_support"][voters.len() - 1];
                        assert_eq!(w["acceptor"], voter);
                        assert_eq!(w["save_line"], i + 1);
                        if voters.len() == 2 {
                            at = Some(i + 1);
                            break;
                        }
                    }
                }
            }
            assert_eq!(choice["first_quorum_line"], at.unwrap());
        }
        let old = room.choice([2, 0], OLD);
        let won = second
            || matches!(
                schedule,
                Return::Four {
                    three_saved: true,
                    ..
                }
            );
        assert_eq!(old.is_some(), won, "{name}: old quorum");
        let born = room
            .tape
            .rows
            .iter()
            .position(|e| e.what == "recover" && e.fields["node"] == 0)
            .unwrap()
            + 1;
        let prep = room
            .tape
            .rows
            .iter()
            .position(|e| {
                e.what == "result"
                    && e.why == "save"
                    && e.fields["record"]["ballot"] == json!([3, 0])
            })
            .unwrap()
            + 1;
        if let Some(line) = old {
            assert!(line < prep);
            assert_eq!(line < born, matches!(schedule, Return::Four { .. }));
        }
        write(dir, &format!("{name}.jsonl"), &data);
        write(
            dir,
            &format!("{name}.report.json"),
            &serde_json::to_vec_pretty(&room.report).unwrap(),
        );
        write(
            dir,
            &format!("{name}.chair.json"),
            &serde_json::to_vec_pretty(&room.chair).unwrap(),
        );
        write(
            dir,
            &format!("{name}.stop.json"),
            &serde_json::to_vec_pretty(&stop).unwrap(),
        );
        room
    }

    fn choice(&self, ballot: [i32; 2], value: &str) -> Option<usize> {
        self.report["choices"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["slot"] == 0 && v["ballot"] == json!(ballot) && v["value"] == value)
            .map(|v| v["first_quorum_line"].as_u64().unwrap() as usize)
    }

    fn last_mail(&self) -> Vec<Input> {
        let last = Life::read(&self.tape, 5, 1, true);
        assert_eq!(promises(&last.inputs, [3, 5]).len(), 3);
        last.inputs
    }
}

fn twins(dir: Option<&Path>, schedule: Return) {
    use Return::*;
    let rooms = [false, true].map(|b| {
        Room::new(
            dir,
            &format!("{schedule:?}-{}", u8::from(b)),
            b,
            schedule,
            Play::Serve,
        )
    });
    let [a, b] = &rooms;
    let x = &a.chair;
    let y = &b.chair;
    let (j, stop) = x.freeze();
    let (k, other) = y.freeze();
    assert_eq!(j, k);
    let ps = promises(&x.inputs, [3, 0]);
    let from = ps.iter().map(|p| p.1).collect::<Vec<_>>();
    assert_eq!(
        from,
        match schedule {
            Early => vec![1, 2, 3],
            Third => vec![1, 3, 2],
            _ => vec![1, 3],
        }
    );
    let disclosed = matches!(schedule, Early | Third);
    assert_eq!(x.saves, y.saves);
    assert_eq!(stop == other, schedule != Early);
    assert_eq!(x.inputs.len(), y.inputs.len());
    let diffs = x
        .inputs
        .iter()
        .zip(&y.inputs)
        .enumerate()
        .filter_map(|(i, (p, q))| (p != q).then_some(i))
        .collect::<Vec<_>>();
    if disclosed {
        let (n, _, empty) = ps.iter().find(|p| p.1 == 2).unwrap();
        assert_eq!(diffs, [*n]);
        assert_eq!(**empty, json!([]));
        let (Input::Message { envelope: ex, .. }, Input::Message { envelope: ey, .. }) =
            (&x.inputs[*n], &y.inputs[*n])
        else {
            unreachable!()
        };
        assert_eq!(
            ey.payload["accepted"],
            json!([{"slot":0,"ballot":[2,0],"value":OLD}])
        );
        let mut restored = ey.clone();
        restored.payload["accepted"] = json!([]);
        assert_eq!(ex, &restored);
        assert_eq!(x.inputs[*n].input_id(), y.inputs[*n].input_id());
    } else {
        assert!(diffs.is_empty());
    }
    assert_eq!(x.letters() == y.letters(), !disclosed);
    assert_eq!(x.answers, y.answers);
    assert_eq!(x.states, y.states, "different private states {schedule:?}");
    assert_eq!(x.states[j + 1]["campaign"]["ready"], true);
    assert!(x.states[j + 1]["learned"].as_object().unwrap().is_empty());
    for r in &rooms {
        assert_eq!(r.choice([3, 0], OLD).is_some(), schedule != NoCustomer);
    }
    let last = a.last_mail();
    let other_mail = b.last_mail();
    let later_identical = last == other_mail;
    if schedule == NoCustomer {
        let before = promises(&last, [3, 5]);
        let after = promises(&other_mail, [3, 5]);
        assert_eq!(before[1].1, 2);
        assert_eq!(after[1].1, 2);
        assert_eq!(*before[1].2, json!([]));
        assert_eq!(*after[1].2, json!([{"slot":0,"ballot":[2,0],"value":OLD}]));
    }
    assert_eq!(later_identical, schedule != NoCustomer);
    if schedule == Late {
        assert_eq!(x.inputs[0].input_id().0, 19);
        assert_eq!(x.inputs[1].input_id().0, 22);
        assert_eq!(a.tape.projection.inputs, b.tape.projection.inputs);
        for (id, ans) in &a.tape.projection.answers {
            assert_eq!(ans.desires, b.tape.projection.answers[id].desires);
        }
        for (_, _, suffix) in promises(&last, [3, 5]) {
            assert_eq!(suffix[0]["ballot"], json!([3, 0]));
            assert_eq!(suffix[0]["value"], OLD);
        }
        dying(dir, a, b);
    }
    println!(
        "{schedule:?}: [3,0] from {from:?}, differing chair inputs {} (of {}), identical chair states after each turn, later [3,5] mail equal: {later_identical}",
        diffs.len(),
        x.inputs.len()
    );
}

fn dying(dir: Option<&Path>, a: &Room, b: &Room) {
    let voter = |r: &Room, i| Life::read(&r.tape, 2, i, true);
    let [d, e] = [voter(a, 0), voter(b, 0)];
    assert_eq!(d.states, e.states);
    assert_eq!(
        d.states.last().unwrap()["accepted"]["0"]["ballot"],
        json!([2, 0])
    );
    assert!(matches!(
        &d.answers.last().unwrap()[..],
        [Desire::Save { .. }, Desire::Send { .. }]
    ));
    let [x, y] = [voter(a, 1), voter(b, 1)];
    assert_ne!(x.saves, y.saves);
    assert_ne!(x.states[0], y.states[0]);
    assert_eq!(x.inputs, y.inputs);
    assert_eq!(x.answers, y.answers);
    let switch = x
        .inputs
        .iter()
        .position(|i| matches!(i,Input::Message{envelope:e,..} if e.payload["type"]=="accept"))
        .unwrap();
    assert_ne!(x.states[switch], y.states[switch]);
    assert_eq!(x.states[switch + 1..], y.states[switch + 1..]);
    assert_ne!(
        a.tape.projection.persistent[&NodeId(2)],
        b.tape.projection.persistent[&NodeId(2)]
    );
    let question = |life: &Life, kind: &str| {
        life.inputs
            .iter()
            .find(|i| matches!(i,Input::Message{envelope:e,..} if e.payload["type"]==kind))
            .unwrap()
            .clone()
    };
    let mut probes = vec![];
    for q in [question(&d, "accept"), question(&x, "prepare")] {
        let start = [x.answer_after(0, &q), y.answer_after(0, &q)];
        let end = [
            x.answer_after(x.inputs.len(), &q),
            y.answer_after(y.inputs.len(), &q),
        ];
        assert_ne!(start[0], start[1]);
        assert_eq!(end[0], end[1]);
        probes.push(json!({"question":q,"birth":start,"end":end}));
    }
    write(
        dir,
        "voter-2.json",
        &serde_json::to_vec_pretty(&json!({"dying":[d,e],"restored":[x,y],"forks":probes}))
            .unwrap(),
    );
}

// The small family excludes a vote by 3. Every other aspect of the
// schedule, including 3's invocation and lack of reply, is unchanged.
fn four(dir: Option<&Path>, late: bool) {
    let mut rooms = vec![];
    for two in [false, true] {
        for three in [false, true] {
            let name = format!(
                "{}-{}{}",
                if late { "missed" } else { "heard" },
                u8::from(two),
                u8::from(three)
            );
            let schedule = Return::Four {
                three_saved: three,
                three_late: late,
            };
            let r = Room::new(dir, &name, two, schedule, Play::Serve);
            let ps = promises(&r.chair.inputs, [3, 0]);
            assert_eq!(
                ps.iter().map(|p| p.1).collect::<Vec<_>>(),
                if late { vec![1, 2] } else { vec![1, 2, 3] }
            );
            assert_eq!(ps[0].2[0]["value"], OLD);
            assert_eq!(ps[1].2.as_array().unwrap().is_empty(), !two);
            if !late {
                assert_eq!(ps[2].2.as_array().unwrap().is_empty(), !three);
            }
            assert!(r.choice([3, 0], OLD).is_some());
            rooms.push(r);
        }
    }
    let [r00, r01, r10, r11] = &rooms[..] else {
        unreachable!()
    };
    for (a, b) in [(r00, r01), (r10, r11)] {
        assert_eq!(a.chair.freeze(), b.chair.freeze());
        assert_eq!(a.chair.inputs == b.chair.inputs, late);
    }
    assert_ne!(r00.chair.freeze(), r10.chair.freeze());
    // The portrait *after* the responsive turn no longer distinguishes
    // any of these histories. The later proposer has all three reports.
    for r in &rooms {
        assert_eq!(r.chair.states, r00.chair.states);
        assert_eq!(r.chair.answers, r00.chair.answers);
        assert_eq!(r.last_mail(), r00.last_mail());
    }
    let stop = r00.chair.freeze().1;
    let fitting = |family: &[&Room]| {
        family
            .iter()
            .filter(|r| r.chair.freeze().1 == stop)
            .map(|r| r.choice([2, 0], OLD).is_some())
            .collect::<Vec<_>>()
    };
    assert_eq!(fitting(&[r00, r10]), [false]);
    assert_eq!(fitting(&[r00, r01, r10, r11]), [false, true]);
    println!(
        "{}: one old, one empty → {{00}} if 3 didn't save; {{00,01}} without that assumption. Four identical portrait histories.",
        if late { "Missed" } else { "Heard" }
    );
    if late {
        play(dir, r00, r01);
    }
}

// The adversary supplies two rooms for the very same hand, even when
// the player chooses to depart from the protocol. No post-selection by outcome.
fn pair(dir: Option<&Path>, movement: Play) -> [Room; 2] {
    let rooms = [false, true].map(|three_saved| {
        let stem = if movement == Play::Serve {
            "missed".to_string()
        } else {
            format!("player-{movement:?}")
        };
        Room::new(
            dir,
            &format!("{stem}-0{}", u8::from(three_saved)),
            false,
            Return::Four {
                three_saved,
                three_late: true,
            },
            movement,
        )
    });
    let [a, b] = &rooms;
    assert_eq!(a.chair.freeze(), b.chair.freeze());
    assert_eq!(a.chair.inputs, b.chair.inputs);
    assert_eq!(a.chair.answers, b.chair.answers);
    assert!(a.choice([2, 0], OLD).is_none() && b.choice([2, 0], OLD).is_some());
    if movement == Play::Serve {
        assert_eq!(a.chair.states, b.chair.states);
        assert_eq!(a.last_mail(), b.last_mail());
        for (_, _, entries) in promises(&a.last_mail(), [3, 5]) {
            assert_eq!(entries[0]["slot"], 0);
            assert_eq!(entries[0]["ballot"], json!([3, 0]));
            assert_eq!(entries[0]["value"], OLD);
        }
    }
    rooms
}

fn play(dir: Option<&Path>, lost: &Room, won: &Room) {
    let [commit, commit_won] = pair(dir, Play::Commit);
    let [reuse_lost, reuse] = pair(dir, Play::Reuse);
    let [wait, wait_won] = pair(dir, Play::Wait);
    for alt in [&commit, &reuse, &wait] {
        assert_eq!(alt.chair.freeze(), lost.chair.freeze());
    }
    assert_eq!(commit_won.report["world"]["tail"], "finalized");
    assert!(commit_won.choice([3, 5], OLD).is_some());
    assert!(reuse_lost.choice([3, 0], NEW).is_some());
    assert!(wait_won.choice([2, 0], OLD).is_some());
    let claims = commit
        .tape
        .rows
        .iter()
        .filter(|e| e.what == "result" && e.why == "commit")
        .map(|e| {
            json!([
                e.fields["node"],
                e.fields["entry"],
                e.fields["outcome"],
                e.fields["reason"]
            ])
        })
        .collect::<Vec<_>>();
    assert_eq!(
        claims,
        [
            json!([0, OLD, "fulfilled", null]),
            json!([5, NEW, "refused", "split_brain"])
        ]
    );
    assert!(commit.choice([3, 5], NEW).is_some());
    assert!(reuse.choice([2, 0], OLD).unwrap() < reuse.choice([3, 0], NEW).unwrap());
    assert!(
        reuse.report["obligations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["proposition"] == "no_conflicting_choices" && p["verdict"] == "violated")
    );
    assert!(
        !reuse
            .tape
            .rows
            .iter()
            .any(|e| e.what == "result" && e.why == "commit")
    );
    assert_eq!(promises(&wait.chair.inputs, [3, 0]).len(), 2);
    assert_eq!(wait.report["choices"], json!([]));
    assert!(wait.tape.projection.pending.is_empty());
    for r in [lost, won] {
        assert!(r.chair.states.last().unwrap()["learned"]["0"] == OLD);
        assert!(r.chair.states.last().unwrap()["learned"]["1"] == NEW);
    }
    write(
        dir,
        "play.json",
        &serde_json::to_vec_pretty(&lost.chair.freeze().1).unwrap(),
    );
    println!(
        "Same stop, four answers: Commit now → 5's conflicting Commit refused; reuse → two conflicting certificates, no Commit; wait → empty inbox at horizon; serve → both slots learned."
    );
}

fn original() {
    let control = |name| {
        let s = replacement_paxos::capture(name, Box::new(io::sink())).unwrap();
        let t = Tape::read(&tape::encode(s.rows())).unwrap();
        Life::read(&t, 0, 1, true)
    };
    let a = control("paxos-volatile-ready");
    let b = control("paxos-volatile-waiting");
    assert_ne!(a.inputs, b.inputs);
    assert_eq!(a.letters(), b.letters());
    assert_eq!(a.states, b.states);
    assert_eq!(a.answers, b.answers);
    println!(
        "Control: the original twins differ at the raw interface, not in decoded letters or portraits."
    );
}

fn suite(dir: Option<&Path>) {
    original();
    for schedule in [
        Return::Early,
        Return::Third,
        Return::Late,
        Return::NoCustomer,
    ] {
        twins(dir, schedule);
    }
    four(dir, false);
    four(dir, true);
}

fn main() {
    let args = env::args_os().skip(1).collect::<Vec<_>>();
    match args.as_slice() {
        [cmd] if cmd == "play" => game::play(),
        [cmd, out] if cmd == "capture" => {
            fs::create_dir(out).expect("give a fresh output directory");
            suite(Some(Path::new(out)));
        }
        _ => {
            eprintln!("usage: resume play | resume capture NEW-DIRECTORY");
            std::process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn control() {
        original();
    }
    #[test]
    fn which_letter() {
        twins(None, Return::Early);
        twins(None, Return::Third);
    }
    #[test]
    fn no_new_customer_no_erasure() {
        twins(None, Return::Late);
        twins(None, Return::NoCustomer);
    }
    #[test]
    fn two_questions_four_moves() {
        four(None, false);
        four(None, true);
    }
}

#[cfg(test)]
mod drawer;

#[cfg(test)]
mod before;

#[cfg(test)]
mod clocks;
