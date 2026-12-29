//! Two challenges to the drawer. Change which voter is redundant.
//! Then deliver a letter after all six reconstructions have converged.
use super::*;

const ORDERS: [[i32; 3]; 6] = [
    [1, 2, 3],
    [1, 3, 2],
    [2, 1, 3],
    [2, 3, 1],
    [3, 1, 2],
    [3, 2, 1],
];

fn room(dir: Option<&Path>, order: [i32; 3], id: usize) -> Room {
    let [a, b, c] = order;
    let name = format!("order-{a}{b}{c}-{id:02b}");
    let two = id & 2 != 0;
    let schedule = Return::Four {
        three_saved: id & 1 != 0,
        three_late: false,
    };
    let t = experiment::run_with_mail(two, schedule, Play::Serve, Some(order)).unwrap();
    Room::observe(dir, &name, two, schedule, Play::Serve, t)
}

fn cuts(room: &Room, order: [i32; 3]) -> [usize; 3] {
    let mut lines = vec![];
    for (i, row) in room.tape.rows.iter().enumerate() {
        let f = &row.fields;
        if row.what == "result"
            && row.why == "save"
            && f["outcome"] == "fulfilled"
            && f["record"] == json!({"record":"accepted","ballot":[3,0],"slot":0,"value":OLD})
        {
            assert_eq!(f["node"], order[lines.len()]);
            lines.push(i + 1);
        }
    }
    assert_eq!(room.choice([3, 0], OLD), Some(lines[1]));
    lines.try_into().unwrap()
}

fn groups<T: PartialEq>(values: &[T]) -> String {
    let mut groups: Vec<Vec<usize>> = vec![];
    for (i, v) in values.iter().enumerate() {
        if let Some(g) = groups.iter_mut().find(|g| &values[g[0]] == v) {
            g.push(i);
        } else {
            groups.push(vec![i]);
        }
    }
    groups
        .iter()
        .map(|g| {
            g.iter()
                .map(|i| format!("{i:02b}"))
                .collect::<Vec<_>>()
                .join("+")
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn prefix(t: &Tape, end: usize) -> Tape {
    Tape::read(&tape::encode(&t.rows[..end])).unwrap()
}

fn vote_order(order: [i32; 3], rooms: &[Room]) {
    let lines = rooms.iter().map(|r| cuts(r, order)).collect::<Vec<_>>();
    let mut stages = vec![];
    for i in 0..3 {
        // End just before and just after the result row. The actor has
        // already closed the answer; only the effect drain is moving.
        let at = |offset| {
            rooms
                .iter()
                .zip(&lines)
                .map(|(r, l)| rebuild(r, l[i] - offset))
                .collect::<Vec<_>>()
        };
        let before = groups(&at(1));
        let after = groups(&at(0));
        if i == 0 {
            stages.push(before.clone());
        }
        assert_eq!(stages.last(), Some(&before));
        let live = rooms
            .iter()
            .zip(&lines)
            .map(|(r, l)| {
                let one = living(&prefix(&r.tape, l[i] - 1));
                let two = living(&prefix(&r.tape, l[i]));
                assert_eq!(one, two);
                one
            })
            .collect::<Vec<_>>();
        assert_eq!(groups(&live), after);
        // Voter 1 held the same old vote in all four rooms. Only voters
        // 2 and 3 can remove a distinction in this family.
        let expected = match (order[..=i].contains(&2), order[..=i].contains(&3)) {
            (false, false) => "00 01 10 11",
            (true, false) => "00+10 01+11",
            (false, true) => "00+01 10+11",
            (true, true) => "00+01+10+11",
        };
        assert_eq!(after, expected);
        stages.push(after);
    }
    println!("{order:?}   {}", stages.join("  ->  "));
}

// These are historian's cuts, not a hint given to the player.
// Group each sensor separately: these aren't nested equivalence classes.
fn handoff(rooms: &[Room], show: bool) {
    for tick in [15, 16] {
        let mut disks = vec![];
        let mut fresh = vec![];
        let mut live = vec![];
        let mut queue = vec![];
        let mut callers = vec![];
        for r in rooms {
            let n = r.tape.rows.partition_point(|e| e.when <= tick);
            let t = prefix(&r.tape, n);
            assert_eq!(t.projection.tick, tick);
            fresh.push(rebuild(r, n));
            live.push(living(&t));
            callers.push(Life::read(&t, 0, 1, true));
            disks.push(t.projection.persistent);
            queue.push(t.projection.pending);
        }
        let all = "00+01+10+11";
        let split = "00 01 10 11";
        let mail = groups(&queue);
        let raw = groups(
            &callers
                .iter()
                .map(|c| (&c.saves, &c.inputs))
                .collect::<Vec<_>>(),
        );
        assert_eq!(groups(&disks), split);
        assert_eq!(groups(&fresh), all);
        assert_eq!(groups(&live), all);
        assert_eq!(
            groups(&callers.iter().map(|c| &c.answers).collect::<Vec<_>>()),
            all
        );
        assert_eq!(
            groups(&callers.iter().map(Life::letters).collect::<Vec<_>>()),
            raw
        );
        if tick == 15 {
            assert_eq!(mail, "00+10 01+11");
            assert_eq!(raw, "00+01 10+11");
        } else {
            assert!(queue.iter().all(Vec::is_empty));
            assert_eq!(raw, split);
        }
        if show {
            println!(
                "tick {tick}: disks [{split}]  fresh & live [{all}]  in flight [{mail}]  chair history [{raw}]"
            );
        }
    }
}

fn mail(rooms: &[Room], order: [i32; 3]) {
    handoff(rooms, order == [1, 2, 3]);
    let a = &rooms[0]; // 00: 1 alone
    let b = &rooms[1]; // 01: 1 and 3
    assert!(a.choice([2, 0], OLD).is_none());
    assert!(b.choice([2, 0], OLD).is_some());
    let end = |r: &Room| r.tape.rows.iter().position(|e| e.when == 16).unwrap();
    let [x, y] = [a, b].map(|r| prefix(&r.tape, end(r)));
    assert_eq!(x.projection.tick, 15);
    assert_eq!(x.projection.inputs, y.projection.inputs);
    // An entire, later round of replies reached 5 before the earlier
    // reply to 0. Insist on all three, not just the two used for adoption.
    let asker = Life::read(&x, 5, 1, true);
    let replies = promises(&asker.inputs, [3, 5]);
    assert_eq!(replies.len(), 3);
    for (_, _, v) in replies {
        assert_eq!(v[0], json!({"slot":0,"ballot":[3,0],"value":OLD}));
    }
    let mut letters = x.projection.pending.clone();
    let idx = letters
        .iter()
        .position(|e| e.from == NodeId(3) && e.to == NodeId(0) && e.payload["type"] == "promise")
        .unwrap();
    let empty = &mut letters[idx];
    assert_eq!((empty.send_tick, empty.deliver_tick), (7, 8));
    assert_eq!(empty.payload["accepted"], json!([]));
    empty.payload["accepted"] = json!([{"slot":0,"ballot":[2,0],"value":OLD}]);
    assert_eq!(letters, y.projection.pending);

    let [p, q] = [&a.chair, &b.chair];
    let j = Life::read(&x, 0, 1, true).inputs.len();
    assert_eq!(p.inputs.len(), q.inputs.len());
    assert_eq!(p.inputs[..j], q.inputs[..j]);
    assert_eq!(p.inputs[j + 1..], q.inputs[j + 1..]);
    assert_ne!(p.inputs[j], q.inputs[j]);
    assert_eq!(p.inputs[j].input_id(), q.inputs[j].input_id());
    for (input, t) in [(&p.inputs[j], &x), (&q.inputs[j], &y)] {
        let Input::Message { envelope, .. } = input else {
            panic!()
        };
        assert_eq!(envelope, &t.projection.pending[idx]);
    }
    assert_eq!(p.answers, q.answers);
    assert!(p.answers[j].is_empty());
    assert_eq!(p.states, q.states);
    assert_eq!(p.states[j], p.states[j + 1]);
    assert_ne!(p.letters(), q.letters());

    if order == [1, 2, 3] {
        println!(
            "00 vs 01: at tick 15, all reconstructed and live portraits agree. At tick 16, chair input {} differs. Neither answer nor portrait changes.",
            j + 1
        );
    }
}

#[test]
fn unopened() {
    let path = env::var_os("RESUME_MAIL_OUT").map(std::path::PathBuf::from);
    if let Some(d) = &path {
        fs::create_dir(d).unwrap();
    }
    for order in ORDERS {
        let rooms = (0..4)
            .map(|id| room(path.as_deref(), order, id))
            .collect::<Vec<_>>();
        vote_order(order, &rooms);
        mail(&rooms, order);
    }
}
