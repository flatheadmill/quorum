//! Negative Tick absence and the `both.jsonl` reversal.
//!
//! In `messenger::film(true, true)` (`letters/both.jsonl`, `tick_interval = 1`),
//! The consistent-cut reader (`reading == 1`, positive Tick attendance) still
//! reports `either order` for:
//!   A: `[2,0]` has a majority of votes (completed when Two saves `[2,0]`)
//!   B: Zero is reborn (and Zero takes `"successor-only"`)
//!
//! Can `B` before `A` actually run with the exact same six endpoint lanes?
//!   1. At `tick_interval = 1`, NO: `Zero` and `Two` never crash in inc 1 and
//!      each receive 15 inc-1 Ticks before horizon `N`, forcing
//!      `recover_tick(0) = N - 15 = recover_tick(2) >= t_save`. Since `recover`
//!      runs between steps (`!self.stepping`) while `Two` saves `[2,0]` during
//!      message delivery inside `step(t_save)`, `A` strictly precedes `B`.
//!   2. At ANY `tick_interval` with `both.jsonl`'s shared-Tick alignment
//!      (`M = 6, N = 20`, leaving `Three` alone at `T_5`), NO: `Two` crashes
//!      before `T_5` and `Zero` recovers after `T_5`. Adding negative Tick
//!      absence (`crash < missed T < recover`, Reading 2 below) flips `both.jsonl`
//!      from `either order` to `A first, always`.
//!   3. Freeing `tick_interval` to `k >= 2` (`M = 5, N = 19`), YES: `Two` saves
//!      `[2,0]`, crashes, and recovers strictly between `T_4 = 4k` and `T_5 = 5k`,
//!      so nobody among `{0, 1, 2, 3}` misses `T_5`. Both `B` before `A` and `A`
//!      before `B` run cleanly with byte-for-byte identical six lanes, and stay
//!      `either order` even under Reading 2.
use super::*;
use std::collections::{HashMap, VecDeque};

const NODES: usize = 6;
type Ballot = (u64, i64);
const OLD_B: Ballot = (2, 0);
const NEW_B: Ballot = (3, 0);

fn ballot(value: &V) -> Option<Ballot> {
    Some((value.get(0)?.as_u64()?, value.get(1)?.as_i64()?))
}

#[derive(Clone, Default, PartialEq)]
struct State {
    latest: BTreeMap<u64, Ballot>,
    voted: BTreeSet<(u64, Ballot)>,
    committed: BTreeSet<u64>,
    took: BTreeSet<String>,
    lives: u64,
}

struct Film {
    name: String,
    path: Vec<(usize, usize)>,
    /// Six endpoint lanes with local names.
    view: [Vec<V>; NODES],
    /// Reading 0: wires only.
    /// Reading 1: wires + positive Tick attendance (`reading == 1`).
    /// Reading 2: wires + positive Tick attendance + negative Tick absence.
    clocks: [[Vec<[usize; NODES]>; NODES]; 3],
    states: [Vec<State>; NODES],
}

fn read_film(name: &str, t: &Tape) -> Film {
    let rows = &t.rows;
    let mut film = Film {
        name: name.to_owned(),
        path: Vec::new(),
        view: Default::default(),
        clocks: Default::default(),
        states: std::array::from_fn(|_| vec![State::default()]),
    };

    // Pass 1: record lane positions, Tick attendance per world tick, and each
    // lane's length immediately before each Tick dispatch phase.
    let mut first_tick_row_idx = BTreeMap::<u64, usize>::new();
    for (idx, row) in rows.iter().enumerate() {
        if row.what == "dispatch" && row.why == "tick" {
            first_tick_row_idx.entry(row.when).or_insert(idx);
        }
    }
    let mut ticks = BTreeMap::<u64, Vec<(usize, usize)>>::new();
    let mut lengths = [0usize; NODES];
    let mut lengths_at_tick_phase = BTreeMap::<u64, [usize; NODES]>::new();
    let mut row_node_pos: Vec<Option<(usize, usize)>> = Vec::with_capacity(rows.len());
    for (idx, row) in rows.iter().enumerate() {
        if let Some((&tick_when, _)) = first_tick_row_idx.iter().find(|&(_, &i)| i == idx) {
            lengths_at_tick_phase.insert(tick_when, lengths);
        }
        let f = &row.fields;
        let node = match row.what.as_str() {
            "header" | "advance" | "partition" | "arm_crash" | "finalize" | "drop" | "deadlock"
            | "external" => {
                row_node_pos.push(None);
                continue;
            }
            "arrive" | "dispatch" => f["to"].as_u64().unwrap() as usize,
            "spawn" | "recover" | "crash" | "close" | "desire" | "attempt" | "result" => {
                f["node"].as_u64().unwrap() as usize
            }
            other => panic!("{name}: unassigned row {other}"),
        };
        lengths[node] += 1;
        row_node_pos.push(Some((node, lengths[node])));
        if row.what == "dispatch" && row.why == "tick" {
            ticks
                .entry(row.when)
                .or_default()
                .push((node, lengths[node]));
        }
    }

    // Reading 2 edges (positive Tick attendance + negative Tick absence):
    // For every world tick `tick_when` that dispatched at least one Tick:
    //   - Present `u` at `p_u`: pre-Tick is `p_u - 1`; Tick itself is `p_u`.
    //   - Absent `u` with snapshot `L = snap[u]`: already crashed at `L` before
    //     Tick (if `L > 0`), and recovers/spawns at `L + 1` after Tick (if `L < lengths[u]`).
    let mut r2_edges: BTreeMap<(usize, usize), Vec<(usize, usize)>> = BTreeMap::new();
    for (&tick_when, present) in &ticks {
        let snap = lengths_at_tick_phase[&tick_when];
        let mut present_map = BTreeMap::<usize, usize>::new();
        for &(u, p) in present {
            present_map.insert(u, p);
        }
        for v in 0..NODES {
            let target = if let Some(&p_v) = present_map.get(&v) {
                Some((v, p_v, true))
            } else if snap[v] < lengths[v] {
                Some((v, snap[v] + 1, false))
            } else {
                None
            };
            let Some((v, tgt_pos, v_present)) = target else {
                continue;
            };
            for (u, &snap_u) in snap.iter().enumerate() {
                if u == v {
                    continue;
                }
                let src_pos = if let Some(&p_u) = present_map.get(&u) {
                    if v_present { p_u - 1 } else { p_u }
                } else {
                    snap_u
                };
                if src_pos > 0 {
                    r2_edges.entry((v, tgt_pos)).or_default().push((u, src_pos));
                }
            }
        }
    }

    let mut inputs = BTreeMap::<u64, V>::new();
    let mut desires = BTreeMap::<u64, V>::new();
    let mut messages = BTreeMap::<u64, V>::new();
    let mut sent = BTreeMap::<u64, (usize, usize)>::new();
    let mut counts = BTreeMap::<String, usize>::new();
    let mut next = |key: String| {
        let n = counts.entry(key).or_default();
        *n += 1;
        *n
    };

    for (idx, row) in rows.iter().enumerate() {
        let Some((node, at)) = row_node_pos[idx] else {
            continue;
        };
        let f = &row.fields;
        film.path.push((node, at));
        if row.what == "attempt" && row.why == "send" {
            sent.insert(f["message_id"].as_u64().unwrap(), (node, at));
        }

        for reading in 0..3 {
            let mut clock = film.clocks[reading][node]
                .last()
                .copied()
                .unwrap_or([0; NODES]);
            clock[node] = at;
            let mut join = |from: usize, there: usize, clocks: &[Vec<[usize; NODES]>; NODES]| {
                if there > 0 {
                    for (mine, theirs) in clock.iter_mut().zip(clocks[from][there - 1]) {
                        *mine = (*mine).max(theirs);
                    }
                }
            };
            if row.what == "arrive" {
                let (from, there) = sent[&f["message_id"].as_u64().unwrap()];
                join(from, there, &film.clocks[reading]);
            }
            if reading == 1 && row.what == "dispatch" && row.why == "tick" {
                for &(other, there) in &ticks[&row.when] {
                    if other != node {
                        join(other, there - 1, &film.clocks[reading]);
                    }
                }
            }
            if reading == 2
                && let Some(deps) = r2_edges.get(&(node, at))
            {
                for &(from, there) in deps {
                    join(from, there, &film.clocks[reading]);
                }
            }
            film.clocks[reading][node].push(clock);
        }

        match (row.what.as_str(), row.why.as_str()) {
            ("dispatch", "client" | "tick" | "message") => {
                let id = f["input_id"].as_u64().unwrap();
                inputs.insert(id, json!(["input", node, next(format!("i{node}"))]));
            }
            ("desire", _) => {
                let id = f["desire_id"].as_u64().unwrap();
                desires.insert(id, json!(["desire", node, next(format!("d{node}"))]));
            }
            ("attempt", "send") => {
                let to = f["to"].as_u64().unwrap();
                let id = f["message_id"].as_u64().unwrap();
                messages.insert(id, json!(["wire", node, to, next(format!("w{node}>{to}"))]));
            }
            _ => {}
        }
        let mut shown = V::Object(f.clone());
        shown["what"] = json!(row.what);
        shown["why"] = json!(row.why);
        let fields = shown.as_object_mut().unwrap();
        for key in ["send_tick", "deliver_tick", "delay"] {
            fields.remove(key);
        }
        let rename = |value: &mut V, names: &BTreeMap<u64, V>| {
            if let Some(id) = value.as_u64() {
                *value = names.get(&id).cloned().unwrap_or(json!(["unbound", id]));
            }
        };
        for (key, names) in [
            ("input_id", &inputs),
            ("parent_input_id", &inputs),
            ("desire_id", &desires),
            ("message_id", &messages),
        ] {
            if let Some(value) = fields.get_mut(key) {
                rename(value, names);
            }
        }
        fields.remove("parent_desire_id");
        if let Some(cut) = fields.get_mut("cut").filter(|cut| !cut.is_null()) {
            rename(&mut cut["input_id"], &inputs);
        }
        if let Some(ids) = fields.get_mut("abandoned_desires") {
            for id in ids.as_array_mut().unwrap() {
                rename(id, &desires);
            }
        }
        assert!(!shown.to_string().contains("unbound"), "unbound: {shown}");
        film.view[node].push(shown);

        let mut state = film.states[node].last().unwrap().clone();
        match (row.what.as_str(), row.why.as_str()) {
            ("result", "save") if f["outcome"] == "fulfilled" => {
                let record = &f["record"];
                if record["record"] == "accepted" {
                    let slot = record["slot"].as_u64().unwrap();
                    let b = ballot(&record["ballot"]).unwrap();
                    state.latest.insert(slot, b);
                    state.voted.insert((slot, b));
                }
            }
            ("result", "commit") if f["outcome"] == "fulfilled" => {
                state.committed.insert(f["slot"].as_u64().unwrap());
            }
            ("dispatch", "client") => {
                state
                    .took
                    .insert(f["message"]["value"].as_str().unwrap_or("?").to_owned());
            }
            ("recover", _) if f["outcome"] == "fulfilled" => state.lives += 1,
            _ => {}
        }
        film.states[node].push(state);
    }

    // Verify that the filmed path itself stays inside a valid cut of all three readings.
    let mut at = [0usize; NODES];
    for &(lane, position) in &film.path {
        at[lane] = position;
        for (other, &pos) in at.iter().enumerate() {
            if pos > 0 {
                for reading in 0..3 {
                    assert!(
                        film.clocks[reading][other][pos - 1]
                            .iter()
                            .zip(&at)
                            .all(|(need, have)| need <= have),
                        "{}: film left a cut of reading {reading} at {at:?}",
                        film.name
                    );
                }
            }
        }
    }
    film
}

type Predicate<'a> = dyn Fn(&[&State; NODES]) -> bool + 'a;

fn walk(film: &Film, reading: usize, scope: &[usize], predicate: &Predicate<'_>) -> (bool, bool) {
    let mut caps = [0u16; NODES];
    for &lane in scope {
        caps[lane] = film.view[lane].len() as u16;
    }
    let is_closed = |at: &[u16; NODES]| -> bool {
        scope.iter().all(|&lane| {
            let p = at[lane] as usize;
            p == 0 || {
                let clock = &film.clocks[reading][lane][p - 1];
                scope
                    .iter()
                    .all(|&other| clock[other] <= at[other] as usize)
            }
        })
    };
    let eval = |at: &[u16; NODES]| -> bool {
        let blank = State::default();
        let mut states: [&State; NODES] = [&blank; NODES];
        for &lane in scope {
            states[lane] = &film.states[lane][at[lane] as usize];
        }
        predicate(&states)
    };

    let start = [0u16; NODES];
    let mut seen: HashMap<[u16; NODES], bool> = HashMap::new();
    let mut q: VecDeque<[u16; NODES]> = VecDeque::new();
    let start_holds = eval(&start);
    let mut has_with = start_holds;
    seen.insert(start, !start_holds);
    q.push_back(start);

    while let Some(at) = q.pop_front() {
        let can_avoid_here = seen[&at];
        for &lane in scope {
            if at[lane] < caps[lane] {
                let mut next = at;
                next[lane] += 1;
                if !is_closed(&next) {
                    continue;
                }
                if let Some(prev_avoid) = seen.get_mut(&next) {
                    if can_avoid_here && !*prev_avoid && !eval(&next) {
                        *prev_avoid = true;
                        q.push_back(next);
                    }
                } else {
                    let h = eval(&next);
                    if h {
                        has_with = true;
                    }
                    let avoid = can_avoid_here && !h;
                    seen.insert(next, avoid);
                    q.push_back(next);
                }
            }
        }
    }
    (has_with, *seen.get(&caps).unwrap_or(&false))
}

fn first_pos(film: &Film, lane: usize, pred: impl Fn(&State) -> bool) -> Option<usize> {
    film.states[lane].iter().position(pred)
}

/// Exact check for monotone predicates given as families of minimal witness event sets:
/// a consistent cut satisfies `A && !B` iff some `W_A` has downward closure not containing any `W_B`.
fn monotone_order(
    film: &Film,
    reading: usize,
    a_wits: &[Vec<(usize, usize)>],
    b_wits: &[Vec<(usize, usize)>],
) -> &'static str {
    let closure = |wit: &[(usize, usize)]| -> [usize; NODES] {
        let mut cut = [0usize; NODES];
        for &(lane, pos) in wit {
            let clk = &film.clocks[reading][lane][pos - 1];
            for (c, &need) in cut.iter_mut().zip(clk) {
                *c = (*c).max(need);
            }
        }
        cut
    };
    let satisfies = |cut: &[usize; NODES], wits: &[Vec<(usize, usize)>]| -> bool {
        wits.iter()
            .any(|w| w.iter().all(|&(lane, pos)| cut[lane] >= pos))
    };
    let a_first = a_wits.iter().any(|w| !satisfies(&closure(w), b_wits));
    let b_first = b_wits.iter().any(|w| !satisfies(&closure(w), a_wits));
    match (a_first, b_first) {
        (true, true) => "either order",
        (true, false) => "A first, always",
        (false, true) => "B first, always",
        (false, false) => "never/simultaneous",
    }
}

fn order_verdict_bfs(
    film: &Film,
    reading: usize,
    scope: &[usize],
    a: &Predicate<'_>,
    b: &Predicate<'_>,
) -> &'static str {
    let a_before_b = walk(film, reading, scope, &|s| a(s) && !b(s)).0;
    let b_before_a = walk(film, reading, scope, &|s| b(s) && !a(s)).0;
    match (a_before_b, b_before_a) {
        (true, true) => "either order",
        (true, false) => "A first, always",
        (false, true) => "B first, always",
        (false, false) => "never/simultaneous",
    }
}

fn state_verdict(film: &Film, reading: usize, scope: &[usize], p: &Predicate<'_>) -> &'static str {
    match walk(film, reading, scope, p) {
        (true, false) => "definitely",
        (true, true) => "possibly",
        (false, _) => "never",
    }
}

fn holds(state: &State, b: Ballot) -> bool {
    state.latest.get(&0) == Some(&b)
}

fn voted(states: &[&State; NODES], slot: u64, b: Ballot) -> usize {
    (1..=3)
        .filter(|&node| states[node].voted.contains(&(slot, b)))
        .count()
}

/// Build a runnable Schema-2 film for any `tick_interval = k >= 2` (`M = 5, N = 19`)
/// matching all six endpoint lanes of `messenger::film(true, true)` (`letters/both.jsonl`).
///   - `zero_first = true`:  Zero recovers & takes NEW strictly before Two saves `[2,0]`.
///   - `zero_first = false`: Two saves `[2,0]` strictly before Zero recovers & takes NEW.
fn run_spaced(k: u64, zero_first: bool) -> Result<Tape> {
    assert!(
        k >= 2,
        "need tick_interval >= 2 so Two can save/crash/recover between T4 and T5"
    );
    let mut h = replacement_paxos::header("paxos-volatile-ready")?;
    h.scenario = format!(
        "both-{}-k{k}",
        if zero_first { "reversed" } else { "forward" }
    );
    h.world.tick_interval = k;
    let mut s = Simulator::new(h, Box::new(io::sink()), scenarios::factory)?;
    let [zero, one, two, three, four, five] = [0, 1, 2, 3, 4, 5].map(NodeId);
    s.spawn_all()?;
    s.crash(four)?;
    s.crash(five)?;

    // T1=k: 0 sends Prepare([2,0]) -> arrives at 1,2,3 at k+1 (before T2=2k).
    // Hold Promises from 1,2,3 until 2k+1 (after T2=2k, before T3=3k).
    for n in [one, two, three] {
        s.partition(n, zero, 2 * k + 1)?;
    }
    assert!(s.run(3 * k)?);
    // End of T3=3k: Zero takes OLD, sends 3 Accepts, crashes K=3.
    s.partition(zero, three, (15 * k + 1) - 3 * k)?;
    let two_at = if zero_first && k >= 3 {
        4 * k + 2
    } else {
        4 * k + 1
    };
    s.partition(zero, two, two_at - 3 * k)?;
    s.arm_crash(zero, s.next_input_id(), 3)?;
    s.client_message(zero, propose(json!(OLD)))?;

    // Tick 3k+1: One saves [2,0] and crashes K=1.
    s.arm_crash(one, s.next_input_id(), 1)?;
    assert!(s.run(3 * k + 1)?);

    // T4=4k: Two and Three get T4. (0 and 1 are dead.)
    assert!(s.run(4 * k)?);
    // Drop duplicate OLD client while Zero is still down (matches both.jsonl).
    s.client_message(zero, propose(json!(OLD)))?;

    if zero_first {
        if k >= 3 {
            // Tick 4k+1: Zero recovers & takes NEW strictly before Two saves [2,0] at 4k+2.
            assert!(s.run(4 * k + 1)?);
        }
        // At k=2, end of tick 4k (after T4=8): Zero recovers & takes NEW strictly before Two at 9.
        s.recover(zero)?;
        s.client_message(zero, propose(json!(NEW)))?;
        s.recover(one)?;
        s.arm_crash(two, s.next_input_id(), 1)?;
        assert!(s.run(two_at)?);
        s.recover(two)?;
    } else {
        // Tick 4k+1: Two saves [2,0], crashes K=1, recovers.
        s.arm_crash(two, s.next_input_id(), 1)?;
        assert!(s.run(two_at)?);
        s.recover(two)?;
        if k >= 3 {
            assert!(s.run(4 * k + 2)?);
        }
        // At k=2, end of tick 4k+1=9 (after Two saved & crashed): Zero recovers & takes NEW.
        s.recover(zero)?;
        s.client_message(zero, propose(json!(NEW)))?;
        s.recover(one)?;
    }

    // T5=5k: 0,1,2,3 all tick together; 0 sends Prepare([3,0]) -> arrives at 1,2 at 5k+1.
    // Hold Promises until 6k+1 (after T6=6k).
    for n in [one, two] {
        s.partition(n, zero, (6 * k + 1) - s.tick())?;
    }
    assert!(s.run(6 * k + 1)?);
    // Hold Accept([3,0]) until 7k+1 (after T7=7k).
    for n in [one, two] {
        s.partition(zero, n, (7 * k + 1) - (6 * k + 1))?;
    }
    assert!(s.run(7 * k + 1)?);
    // Hold Accepted([3,0]) until 9k (deliver runs before T9=9k -> Chosen arrives at 9k+1, after T9).
    for n in [one, two] {
        s.partition(n, zero, (9 * k) - (7 * k + 1))?;
    }
    assert!(s.run(9 * k)?);
    // End of T9=9k: 5 recovers and takes third-customer.
    s.recover(five)?;
    s.client_message(five, propose(json!("third-customer")))?;
    // Hold 5->3 across T11=11k so Three gets its 11th inc-0 Tick before crashing.
    s.partition(five, three, (11 * k + 1) - 9 * k)?;

    // T10=10k: 5 sends Prepare([3,5]) -> arrives at 1,2 at 10k+1. Hold Promises until 11k+1.
    assert!(s.run(10 * k)?);
    for n in [one, two] {
        s.partition(n, five, (11 * k + 1) - 10 * k)?;
    }
    // T11=11k: Three gets its 11th inc-0 Tick, then crashes.
    assert!(s.run(11 * k)?);
    s.crash(three)?;
    // 11k+1: 5 gets Promises, sends Accept([3,5]) -> hold until 12k+1.
    assert!(s.run(11 * k + 1)?);
    for n in [one, two] {
        s.partition(five, n, (12 * k + 1) - (11 * k + 1))?;
    }
    assert!(s.run(12 * k + 1)?);
    // 12k+1: 1,2 send Accepted([3,5]) -> hold until 13k+1.
    for n in [one, two] {
        s.partition(n, five, (13 * k + 1) - (12 * k + 1))?;
    }
    assert!(s.run(13 * k + 1)?);
    // 13k+1: 5 commits 0,1,2 and sends Chosen([3,5]) -> hold to 0,1,2,3 until 14k+1.
    for n in [zero, one, two, three] {
        s.partition(five, n, (14 * k + 1) - (13 * k + 1))?;
    }
    assert!(s.run(14 * k)?);
    // End of T14=14k: Three recovers.
    s.recover(three)?;
    // 15k+1: 0->3 expires; hold 3->0 replies until 16k+1.
    assert!(s.run(15 * k)?);
    s.partition(three, zero, (16 * k + 1) - 15 * k)?;
    assert!(s.run(19 * k)?);
    let t = finalize(s)?;
    examine(&t);
    Ok(t)
}

fn event_tick(t: &Tape, pred: impl Fn(&tape::Event) -> bool) -> (usize, u64) {
    t.rows
        .iter()
        .enumerate()
        .find_map(|(i, e)| pred(e).then_some((i + 1, e.when)))
        .unwrap()
}

#[test]
fn tick_absence() -> Result<()> {
    let out = env::var_os("ABSENCE_OUT");
    let dir = out.as_deref().map(Path::new);
    if let Some(d) = dir {
        fs::create_dir(d).unwrap();
    }

    // Regenerate all four letters films directly from `messenger::film` and
    // verify Reading 2 soundness across every one of them.
    let mut orig_tape = None;
    for (one, two, name) in [
        (false, false, "repeat"),
        (true, false, "adopt"),
        (false, true, "other"),
        (true, true, "both"),
    ] {
        let t = messenger::film(one, two)?;
        let _ = read_film(&format!("letters/{name}.jsonl"), &t);
        if one && two {
            orig_tape = Some(t);
        }
    }
    let orig_t = orig_tape.unwrap();
    let rev_k2_t = run_spaced(2, true)?;
    let fwd_k2_t = run_spaced(2, false)?;
    let rev_k10_t = run_spaced(10, true)?;
    let fwd_k10_t = run_spaced(10, false)?;

    for (fname, t) in [
        ("both-orig-k1.jsonl", &orig_t),
        ("both-reversed-k2.jsonl", &rev_k2_t),
        ("both-forward-k2.jsonl", &fwd_k2_t),
        ("both-reversed-k10.jsonl", &rev_k10_t),
        ("both-forward-k10.jsonl", &fwd_k10_t),
    ] {
        write(dir, fname, &tape::encode(&t.rows));
    }

    let orig = read_film("orig (k=1, M=6)", &orig_t);
    let rev_k2 = read_film("rev  (k=2, M=5)", &rev_k2_t);
    let fwd_k2 = read_film("fwd  (k=2, M=5)", &fwd_k2_t);
    let rev_k10 = read_film("rev  (k=10, M=5)", &rev_k10_t);
    let fwd_k10 = read_film("fwd  (k=10, M=5)", &fwd_k10_t);

    assert_eq!(
        orig.view.iter().map(Vec::len).collect::<Vec<_>>(),
        [181, 142, 144, 104, 2, 133]
    );
    for (t, f) in [
        (&rev_k2_t, &rev_k2),
        (&fwd_k2_t, &fwd_k2),
        (&rev_k10_t, &rev_k10),
        (&fwd_k10_t, &fwd_k10),
    ] {
        assert_eq!(
            orig.view, f.view,
            "{} must match both.jsonl on all 6 lanes",
            f.name
        );
        assert_eq!(orig.clocks[0], f.clocks[0], "{} shares wire clocks", f.name);
        assert_ne!(
            orig.clocks[1], f.clocks[1],
            "{} differs from M=6 clocks[1]",
            f.name
        );
        assert_eq!(
            rev_k2.clocks[1], f.clocks[1],
            "{} shares M=5 clocks[1]",
            f.name
        );
        assert_eq!(
            rev_k2.clocks[2], f.clocks[2],
            "{} shares M=5 clocks[2]",
            f.name
        );
        let overlap = together(t);
        assert_eq!(
            overlap.len(),
            2,
            "{} still has One+Two [2,0] overlap",
            f.name
        );
    }

    for (label, t, expect_b_first) in [
        ("orig (k=1,  M=6)", &orig_t, false),
        ("rev  (k=2,  M=5)", &rev_k2_t, true),
        ("fwd  (k=2,  M=5)", &fwd_k2_t, false),
        ("rev  (k=10, M=5)", &rev_k10_t, true),
        ("fwd  (k=10, M=5)", &fwd_k10_t, false),
    ] {
        let two_save = event_tick(t, |e| {
            e.what == "result"
                && e.why == "save"
                && e.fields["node"] == 2
                && e.fields["record"]["record"] == "accepted"
                && e.fields["record"]["ballot"] == json!([2, 0])
        });
        let zero_rebirth = event_tick(t, |e| {
            e.what == "recover" && e.fields["node"] == 0 && e.fields["incarnation"] == 1
        });
        let zero_new = event_tick(t, |e| {
            e.what == "dispatch"
                && e.why == "client"
                && e.fields["to"] == 0
                && e.fields["message"]["value"] == NEW
        });
        if expect_b_first {
            assert!(zero_rebirth.0 < zero_new.0 && zero_new.0 < two_save.0);
        } else {
            assert!(two_save.0 < zero_rebirth.0 && zero_rebirth.0 < zero_new.0);
        }
        println!(
            "{label}: Two saves [2,0] @ line {:>3} (t={:>2}) | Zero reborn @ line {:>3} (t={:>2}) | Zero takes NEW @ line {:>3} (t={:>2})",
            two_save.0, two_save.1, zero_rebirth.0, zero_rebirth.1, zero_new.0, zero_new.1
        );
    }

    let old_won: Box<Predicate> = Box::new(|s| voted(s, 0, OLD_B) >= 2);
    let reborn: Box<Predicate> = Box::new(|s| s[0].lives >= 1);
    let request: Box<Predicate> = Box::new(|s| s[0].took.contains(NEW));
    let carried: Box<Predicate> = Box::new(|s| voted(s, 0, NEW_B) >= 2);
    let commit: Box<Predicate> = Box::new(|s| s[0].committed.contains(&1));
    let one_two: Box<Predicate> = Box::new(|s| holds(s[1], OLD_B) && holds(s[2], OLD_B));
    let others_hold: Box<Predicate> =
        Box::new(|s| holds(s[3], OLD_B) && (holds(s[1], OLD_B) || holds(s[2], OLD_B)));

    for (film, expected_r2_ab) in [(&orig, "A first, always"), (&rev_k2, "either order")] {
        println!("\nFilm group: {}", film.name);
        for (label, scope, pred, expected) in [
            (
                "One and Two hold [2,0] together",
                &[1usize, 2][..],
                &one_two,
                "definitely",
            ),
            (
                "Three holds [2,0] with One or Two",
                &[1usize, 2, 3][..],
                &others_hold,
                "never",
            ),
        ] {
            let r0 = state_verdict(film, 0, scope, pred);
            let r1 = state_verdict(film, 1, scope, pred);
            let r2 = state_verdict(film, 2, scope, pred);
            assert_eq!((r0, r1, r2), (expected, expected, expected));
            println!("  {label:<38}: R0={r0:<12} | R1={r1:<12} | R2={r2:<12}");
        }
        let vote_wits = |b: Ballot| -> Vec<Vec<(usize, usize)>> {
            let voters: Vec<(usize, usize)> = (1..=3)
                .filter_map(|n| first_pos(film, n, |s| s.voted.contains(&(0, b))).map(|p| (n, p)))
                .collect();
            let mut pairs = Vec::new();
            for i in 0..voters.len() {
                for j in (i + 1)..voters.len() {
                    pairs.push(vec![voters[i], voters[j]]);
                }
            }
            pairs
        };
        let old_wits = vote_wits(OLD_B);
        let new_wits = vote_wits(NEW_B);
        let reborn_wits = vec![vec![(0, first_pos(film, 0, |s| s.lives >= 1).unwrap())]];
        let req_wits = vec![vec![(
            0,
            first_pos(film, 0, |s| s.took.contains(NEW)).unwrap(),
        )]];
        let commit_wits = vec![vec![(
            0,
            first_pos(film, 0, |s| s.committed.contains(&1)).unwrap(),
        )]];

        for (label, scope, a, b, aw, bw, expected) in [
            (
                "A:[2,0] majority vs B:Zero reborn",
                &[0usize, 1, 2, 3][..],
                &old_won,
                &reborn,
                &old_wits,
                &reborn_wits,
                ("either order", "either order", expected_r2_ab),
            ),
            (
                "A:[2,0] majority vs B:Zero takes NEW",
                &[0usize, 1, 2, 3][..],
                &old_won,
                &request,
                &old_wits,
                &req_wits,
                ("either order", "either order", expected_r2_ab),
            ),
            (
                "A:[2,0] majority vs B:[3,0] majority",
                &[1usize, 2, 3][..],
                &old_won,
                &carried,
                &old_wits,
                &new_wits,
                ("A first, always", "A first, always", "A first, always"),
            ),
            (
                "A:[2,0] majority vs B:Zero commits 1",
                &[0usize, 1, 2, 3][..],
                &old_won,
                &commit,
                &old_wits,
                &commit_wits,
                ("A first, always", "A first, always", "A first, always"),
            ),
        ] {
            let r0 = monotone_order(film, 0, aw, bw);
            let r1 = monotone_order(film, 1, aw, bw);
            let r2 = monotone_order(film, 2, aw, bw);
            assert_eq!((r0, r1, r2), expected, "unexpected verdict for {label}");
            assert_eq!(r1, order_verdict_bfs(film, 1, scope, a, b));
            assert_eq!(r2, order_verdict_bfs(film, 2, scope, a, b));
            if scope.len() <= 3 {
                assert_eq!(r0, order_verdict_bfs(film, 0, scope, a, b));
            }
            println!("  {label:<38}: R0={r0:<16} | R1={r1:<16} | R2={r2:<16}");
        }
    }
    Ok(())
}
