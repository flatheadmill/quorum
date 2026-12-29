//! Six clocks. What survives when we give back the simulator's global order?
use super::*;
mod lanes;
use lanes::{bracket, endpoints};
use quorum::{
    Simulator,
    multi_paxos::propose,
    replay::{self, Mode},
    scenarios,
};
use std::collections::{BTreeMap, BTreeSet};

// At 12 Zero's first life ends after sending three Accepts. Tick is a
// real local input; space it out, don't edit it out of the transcript.
fn start() -> Result<Simulator> {
    let mut h = replacement_paxos::header("paxos-volatile-ready")?;
    h.scenario = "six-clocks".into();
    h.world.tick_interval = 10;
    let mut s = Simulator::new(h, Box::new(io::sink()), scenarios::factory)?;
    s.spawn_all()?;
    s.crash(NodeId(4))?;
    s.crash(NodeId(5))?;
    assert!(s.run(12)?);
    s.arm_crash(NodeId(0), s.next_input_id(), 3)?;
    s.client_message(NodeId(0), propose(json!(OLD)))?;
    Ok(s)
}

// R = return of Zero, C = dispatch of the new client request.
// 1 and 3 die after their Save, 2 before. No voter replies.
// In the second experiment 3 stays alive, with both roads held.
fn deal(order: &str, roads: Option<(u64, u64)>, cards: usize) -> Result<Simulator> {
    let mut s = start()?;
    let zero = NodeId(0);
    let actions = || (13..).zip(order.chars());
    for (at, action) in actions() {
        if let Some(id) = action.to_digit(10) {
            s.partition(zero, NodeId(id as i32), at - 12)?;
        }
    }
    if let Some((at, reply)) = roads {
        s.partition(zero, NodeId(3), at - 12)?;
        s.partition(NodeId(3), zero, reply - 12)?;
    }
    for (at, action) in actions().take(cards) {
        match action {
            'R' => {
                assert!(s.run(at)?);
                s.recover(zero)?;
            }
            'C' => {
                assert!(s.run(at)?);
                s.client_message(zero, propose(json!(NEW)))?;
            }
            digit => {
                let id = NodeId(digit.to_digit(10).unwrap() as i32);
                s.arm_crash(id, s.next_input_id(), usize::from(id != NodeId(2)))?;
                assert!(s.run(at)?);
            }
        }
    }
    Ok(s)
}

fn shoot(order: &str, roads: Option<(u64, u64)>) -> Result<Tape> {
    finish(deal(order, roads, order.len())?, 1..=3)
}

fn finish(mut s: Simulator, voters: std::ops::RangeInclusive<i32>) -> Result<Tape> {
    for id in voters {
        if s.live_incarnation(NodeId(id)).is_none() {
            s.recover(NodeId(id))?;
        }
    }
    assert!(s.run(27)?);
    finalize(s)
}

fn finalize(mut s: Simulator) -> Result<Tape> {
    s.finalize("horizon")?;
    s.check_projection()?;
    let data = tape::encode(s.rows());
    let t = Tape::read(&data)?;
    assert!(t.projection.pending.is_empty());
    assert_eq!(
        replay::replay(&t, Mode::Strict, scenarios::factory)?.uncertified_answers,
        0
    );
    Ok(t)
}

fn examine(t: &Tape) -> V {
    let account = paxos_account::examine(&tape::encode(&t.rows));
    assert!(account["world"]["error"].is_null());
    assert!(
        account["obligations"]
            .as_array()
            .unwrap()
            .iter()
            .all(|o| o["verdict"] != "violated")
    );
    account
}

fn order_in_world(t: &Tape) -> [usize; 3] {
    let account = examine(t);
    let choice = |ballot, slot, value: &str| {
        let c = account["choices"]
            .as_array()
            .unwrap()
            .iter()
            .find(|x| x["ballot"] == json!([ballot, 0]) && x["slot"] == slot && x["value"] == value)
            .unwrap();
        let line = c["first_quorum_line"].as_u64().unwrap() as usize;
        let e = &t.rows[line - 1];
        assert_eq!(e.what, "result");
        assert_eq!(e.why, "save");
        assert_eq!(e.fields["outcome"], "fulfilled");
        assert_eq!(
            e.fields["record"],
            json!({"record":"accepted","ballot":[ballot,0],"slot":slot,"value":value})
        );
        line
    };
    [choice(2, 0, OLD), choice(3, 0, OLD), choice(3, 1, NEW)]
}

// Changes in whether a majority's LATEST durable acceptances in
// slot zero are [2,0]. A later promise is not a new acceptance.
fn together(t: &Tape) -> Vec<usize> {
    let mut holders = BTreeSet::new();
    let mut changes = vec![];
    for (i, r) in t.rows.iter().enumerate() {
        if r.what != "result" || r.why != "save" || r.fields["outcome"] != "fulfilled" {
            continue;
        }
        let record = &r.fields["record"];
        if record["record"] != "accepted" || record["slot"] != 0 {
            continue;
        }
        let voter: NodeId = r.get("node").unwrap();
        let held = holders.len() >= 2;
        if record["ballot"] == json!([2, 0]) {
            assert_eq!(record["value"], OLD);
            holders.insert(voter);
        } else {
            holders.remove(&voter);
        }
        if held != (holders.len() >= 2) {
            changes.push(i + 1);
        }
    }
    changes
}

fn lives(t: &Tape) -> Vec<Life> {
    let chair = Life::read(t, 0, 1, true);
    let votes = promises(&chair.inputs, [3, 0]);
    let old = json!([{"slot":0,"ballot":[2,0],"value":OLD}]);
    assert_eq!(
        votes
            .iter()
            .map(|(_, who, v)| (*who, *v))
            .collect::<Vec<_>>(),
        [(1, &old), (2, &json!([])), (3, &old)]
    );
    let mut all = vec![chair];
    for (&id, &last) in &t.projection.incarnations {
        for inc in 0..=last.0 {
            if (id.0, inc) != (0, 1) {
                all.push(Life::read(t, id.0, inc, true));
            }
        }
    }
    all
}

fn shuffles() -> BTreeSet<String> {
    let mut orders = BTreeSet::from(["RC".to_string()]);
    for voter in ['1', '2', '3'] {
        let mut next = BTreeSet::new();
        for s in orders {
            for i in 0..=s.len() {
                let mut order = s.clone();
                order.insert(i, voter);
                next.insert(order);
            }
        }
        orders = next;
    }
    orders
}

fn shuffle(dir: Option<&Path>) -> Result<()> {
    let mut chair = BTreeSet::new();
    let mut everyone = BTreeSet::new();
    let mut results = [0; 3];
    let mut same = None;
    let mut cases = BTreeMap::new();
    let mut forks = vec![];
    let orders = shuffles();
    assert_eq!(orders.len(), 60);
    for order in orders {
        let t = shoot(&order, None)?;
        let [choice, again, new] = order_in_world(&t);
        assert!(choice < again && again < new);
        let birth = t
            .rows
            .iter()
            .position(|e| e.what == "recover" && e.fields["node"] == 0)
            .unwrap()
            + 1;
        let client = t
            .rows
            .iter()
            .position(|e| {
                e.what == "dispatch"
                    && e.why == "client"
                    && e.fields["message"] == propose(json!(NEW))
            })
            .unwrap()
            + 1;
        assert!(birth < client);
        let outcome = if choice < birth {
            0
        } else if choice < client {
            1
        } else {
            2
        };
        results[outcome] += 1;

        let lanes = endpoints(&t, true);
        let suffix = tape::encode(&t.rows[t.rows.partition_point(|e| e.when < 18)..]);
        let mut people = lives(&t);
        let raw = serde_json::to_vec(&people).unwrap();
        let zero = serde_json::to_vec(&people[0]).unwrap();
        if same.is_none() {
            assert_eq!(bracket(&lanes, 3, "promise"), [3]);
            write(
                dir,
                "shuffle.json",
                &serde_json::to_vec_pretty(&lanes).unwrap(),
            );
        }
        // In this family the global dispatch counter is the ONLY leak
        // in the Rust lives. Keep even the envelope's raw identifiers.
        for life in &mut people {
            for (i, input) in life.inputs.iter_mut().enumerate() {
                let (Input::Client { input_id, .. }
                | Input::Tick { input_id, .. }
                | Input::Message { input_id, .. }) = input;
                *input_id = InputId(i as u64);
            }
        }
        let observation = (lanes, suffix, serde_json::to_vec(&people).unwrap());
        assert!(
            same.get_or_insert_with(|| observation.clone()) == &observation,
            "{order}"
        );
        write(dir, &format!("{order}.jsonl"), &tape::encode(&t.rows));
        if matches!(order.as_str(), "13RC2" | "1R2C3") {
            forks.push(closed_doors(dir, &order, &t)?);
        }
        if matches!(order.as_str(), "13RC2" | "1R3C2" | "1R2C3") {
            cases.insert(order, (outcome, raw.clone(), zero.clone()));
        }
        everyone.insert(raw);
        chair.insert(zero);
    }
    assert_eq!(forks.len(), 2);
    assert!(forks[0] == forks[1]); // Zero's raw transcript up to Three's reply
    assert_eq!(results, [10, 20, 30]);
    assert_eq!((chair.len(), everyone.len()), (4, 24));
    let [x, y, z] = ["13RC2", "1R3C2", "1R2C3"].map(|s| &cases[s]);
    assert_eq!([x.0, y.0, z.0], [0, 1, 2]);
    assert!(x.1 == y.1 && y.1 != z.1);
    assert!(x.2 == y.2 && y.2 == z.2);
    println!(
        "60 orders: {results:?} before birth / between / after request. Raw lives: 24 groups; chair: 4; six endpoint lanes: 1."
    );
    Ok(())
}

// A storm, called after the same customer turn in each film.
// Return the chair's entire raw experience up to (not including)
// Three's new Promise, the first letter that differs.
fn closed_doors(dir: Option<&Path>, order: &str, original: &Tape) -> Result<Vec<u8>> {
    let mut s = deal(order, None, 4)?;
    assert!(s.rows() == &original.rows[..s.rows().len()]);
    let last = s.rows().last().unwrap();
    assert_eq!(last.what, "close");
    assert_eq!(last.fields["node"], 0);
    assert_eq!(last.fields["input_id"], 13);
    for id in 1..=3 {
        if s.live_incarnation(NodeId(id)).is_some() {
            s.crash(NodeId(id))?;
        }
    }
    assert_eq!(s.pending().len(), 1);
    assert!(s.run(17)?);
    let drop = s.rows().last().unwrap();
    assert_eq!(drop.what, "drop");
    assert_eq!(drop.fields["reason"], "crashed_recipient");
    assert_eq!(drop.fields["message"]["ballot"], json!([2, 0]));
    let t = finish(s, 2..=3)?;
    let account = examine(&t);
    assert_eq!(
        t.projection.persistent[&NodeId(1)].last().unwrap(),
        &json!({"record":"accepted","ballot":[2,0],"slot":0,"value":OLD})
    );
    let early = order == "13RC2";
    let entries = if early { vec![OLD, NEW] } else { vec![NEW] };
    let chosen = &t.projection.chosen[&NodeId(0)];
    let choices = account["choices"].as_array().unwrap();
    assert_eq!(choices.len(), entries.len() + usize::from(early));
    assert_eq!(
        choices
            .iter()
            .any(|c| c["ballot"] == json!([2, 0]) && c["slot"] == 0 && c["value"] == OLD),
        early
    );
    assert_eq!(chosen.len(), entries.len());
    for (i, entry) in entries.iter().enumerate() {
        assert_eq!(chosen[&Slot(i as u64)], *entry);
        assert!(
            choices
                .iter()
                .any(|c| c["ballot"] == json!([3, 0]) && c["slot"] == i && c["value"] == *entry)
        );
    }
    write(
        dir,
        &format!("closed-{order}.jsonl"),
        &tape::encode(&t.rows),
    );
    println!("Closed after C in {order}: Zero commits {entries:?}");
    let chair = Life::read(&t, 0, 1, true);
    let replies = promises(&chair.inputs, [3, 0]);
    let [(_, 2, empty), (j, 3, report)] = replies[..] else {
        panic!("unexpected Promises")
    };
    assert_eq!(*empty, json!([]));
    assert_eq!(
        *report,
        if early {
            json!([{"slot":0,"ballot":[2,0],"value":OLD}])
        } else {
            json!([])
        }
    );
    Ok(serde_json::to_vec(&(
        &chair.saves,
        &chair.inputs[..j],
        &chair.answers[..j],
        &chair.states[..=j],
    ))
    .unwrap())
}

fn crossing(dir: Option<&Path>) -> Result<()> {
    let mut same = None;
    let mut clocks = vec![];
    for at in [21, 25] {
        let t = shoot("12RC", Some((at, 26)))?;
        let [old, again, new] = order_in_world(&t);
        let claims = t
            .rows
            .iter()
            .enumerate()
            .filter(|(_, e)| {
                e.what == "result"
                    && e.why == "commit"
                    && e.fields["node"] == 0
                    && e.fields["outcome"] == "fulfilled"
            })
            .map(|(i, e)| (i + 1, e.get::<Slot>("slot").unwrap()))
            .collect::<Vec<_>>();
        let [(first, Slot(0)), (commit, Slot(1))] = claims[..] else {
            panic!("Zero's commits: {claims:?}")
        };
        assert!(again < new && new < first && first < commit);
        let held = together(&t);
        assert_eq!(t.rows[old - 1].when, at);
        if at == 21 {
            assert!(old < again);
            assert_eq!(held.len(), 2);
            assert_eq!(held[0], old);
            assert!(held[1] < again);
        } else {
            assert!(commit < old);
            assert!(held.is_empty());
        }
        let lanes = endpoints(&t, false);
        let portraits = lives(&t)
            .into_iter()
            .map(|life| json!([life.letters(), life.answers, life.states]))
            .collect::<Vec<_>>();
        if same.is_none() {
            assert_eq!(bracket(&lanes, 3, "accepted"), [3]);
            write(
                dir,
                "crossing.json",
                &serde_json::to_vec_pretty(&lanes).unwrap(),
            );
        }
        let observation = (lanes, portraits);
        assert!(same.get_or_insert_with(|| observation.clone()) == &observation);
        clocks.push(endpoints(&t, true));
        write(dir, &format!("three-{at}.jsonl"), &tape::encode(&t.rows));
        println!(
            "Three at {at}: old, carried, new, both Commits: {old} {again} {new} {first} {commit}; latest quorum toggles: {held:?}"
        );
    }
    assert!(clocks[0] != clocks[1]);

    Ok(())
}

// One road opens earlier. Same votes and Promise reports. This time
// Zero already received the old Accepted before asking for new votes.
fn open(dir: Option<&Path>) -> Result<()> {
    let t = shoot("12RC", Some((21, 22)))?;
    let [old, again, new] = order_in_world(&t);
    assert!(old < again && again < new);
    assert_eq!(together(&t).first(), Some(&old));
    let people = lives(&t);
    let chair = &people[0];
    let reports = promises(&chair.inputs, [3, 0]);
    let j = reports[0].0 - 1;
    let Input::Message { envelope: e, .. } = &chair.inputs[j] else {
        panic!()
    };
    assert_eq!(e.from, NodeId(3));
    assert_eq!(e.payload["type"], "accepted");
    assert_eq!(e.payload["ballot"], json!([2, 0]));
    assert!(chair.answers[reports[1].0].iter().any(|d| matches!(d,
        Desire::Send { message, .. } if message["type"]=="accept" && message["ballot"]==json!([3,0])
    )));
    assert!(chair.answers[j].is_empty());
    assert_eq!(chair.states[j], chair.states[j + 1]);
    let lanes = endpoints(&t, false);
    assert_eq!(bracket(&lanes, 1, "promise"), [1, 2, 3]);
    write(dir, "open.jsonl", &tape::encode(&t.rows));
    write(
        dir,
        "open.json",
        &serde_json::to_vec_pretty(&lanes).unwrap(),
    );
    Ok(())
}

#[test]
fn six_clocks() -> Result<()> {
    let out = env::var_os("CLOCKS_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }
    let early = before::film(3, 2)?;
    let late = before::film(2, 3)?;
    for (id, pair) in [(2, (5, 3)), (3, (3, 5))] {
        let ticks = |t: &Tape| {
            Life::read(t, id, 0, true)
                .inputs
                .iter()
                .filter(|i| matches!(i, Input::Tick { .. }))
                .count()
        };
        assert_eq!((ticks(&early), ticks(&late)), pair);
    }
    shuffle(dir)?;
    crossing(dir)?;
    open(dir)
}

mod refusal;

mod messenger;

mod absence;
mod number;
mod stubs;
mod thread;
