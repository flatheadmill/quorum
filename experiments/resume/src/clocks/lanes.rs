//! Strip scheduler testimony. Join endpoints without sorting any clocks.
use super::{BTreeMap, NEW, OLD, Tape, V, json};

// Only for these drop-free schema-2 films. An endpoint keeps its ordered
// boundary rows, including local effects, interruptions and restarts.
// No guessing where another protocol might put an ID inside a payload.
pub(super) type Lanes = [Vec<V>; 6];
type Names = BTreeMap<u64, V>;

fn rename(v: &mut V, names: &Names) {
    if !v.is_null() {
        *v = names[&v.as_u64().unwrap()].clone();
    }
}

pub(super) fn endpoints(t: &Tape, keep_envelope_clocks: bool) -> Lanes {
    project(&t.rows, keep_envelope_clocks)
}

pub(super) fn project<'a>(
    events: impl IntoIterator<Item = &'a quorum::tape::Event>,
    keep_envelope_clocks: bool,
) -> Lanes {
    let mut lanes = Lanes::default();
    let (mut inputs, mut desires, mut messages) = (Names::new(), Names::new(), Names::new());
    for e in events {
        let node: usize = match e.what.as_str() {
            "header" | "advance" | "partition" | "arm_crash" | "finalize" => continue,
            "external" | "arrive" | "dispatch" => e.get("to").unwrap(),
            "spawn" | "recover" | "crash" | "close" | "desire" | "attempt" | "result" => {
                e.get("node").unwrap()
            }
            other => panic!("unassigned event {other}"),
        };
        let lane = &mut lanes[node];
        let mut row = json!(e);
        let f = row.as_object_mut().unwrap();
        f.remove("seq");
        f.remove("when");
        if !keep_envelope_clocks {
            for key in ["send_tick", "deliver_tick", "delay"] {
                f.remove(key);
            }
        }

        // Each binder gets the address of its defining row, starting
        // at 1 within that node, across all its lifetimes. Client inputs
        // bind at admission; messages at the sender's attempt.
        let name = json!([node, lane.len() + 1]);
        let binding = match (e.what.as_str(), e.why.as_str()) {
            ("external", "client") | ("dispatch", "tick" | "message") => {
                Some((&mut inputs, "input_id"))
            }
            ("desire", _) => Some((&mut desires, "desire_id")),
            ("attempt", "send") => Some((&mut messages, "message_id")),
            _ => None,
        };
        if let Some((names, key)) = binding {
            assert!(names.insert(e.get(key).unwrap(), name).is_none());
        }
        for (key, namespace) in [
            ("input_id", &inputs),
            ("parent_input_id", &inputs),
            ("desire_id", &desires),
            ("parent_desire_id", &desires),
            ("message_id", &messages),
        ] {
            if let Some(v) = f.get_mut(key) {
                rename(v, namespace);
            }
        }
        if let Some(cut) = f.get_mut("cut").filter(|v| !v.is_null()) {
            rename(&mut cut["input_id"], &inputs);
        }
        if let Some(ids) = f.get_mut("abandoned_desires") {
            for id in ids.as_array_mut().unwrap() {
                rename(id, &desires);
            }
        }
        lane.push(row);
    }
    lanes
}

// From the six lanes alone: close a prefix under local predecessors
// and matched send attempt -> arrival. Each count includes the event at
// that position. A send result isn't presumed to precede remote receipt.
fn past(lanes: &Lanes, node: usize, end: usize) -> [usize; 6] {
    let mut cut = [0; 6];
    let mut need = vec![(node, end)];
    while let Some((actor, n)) = need.pop() {
        if n <= cut[actor] {
            continue;
        }
        for row in &lanes[actor][cut[actor]..n] {
            if row["what"] == "arrive" {
                let [from, at]: [usize; 2] =
                    serde_json::from_value(row["message_id"].clone()).unwrap();
                let send = &lanes[from][at - 1];
                assert_eq!(send["what"], "attempt");
                assert_eq!(send["why"], "send");
                assert_eq!(send["node"], from);
                assert_eq!(row["from"], from);
                assert_eq!(row["message_id"], send["message_id"]);
                assert_eq!(send["from_incarnation"], row["from_incarnation"]);
                assert_eq!(send["to"], actor);
                assert_eq!(send["message"], row["message"]);
                assert_eq!(send["desire_id"], row["parent_desire_id"]);
                need.push((from, at));
            }
        }
        cut[actor] = n;
    }
    cut
}

fn vote(lane: &[V], ballot: i32, slot: usize, value: &str) -> Option<usize> {
    let record = json!({"record":"accepted", "ballot":[ballot,0], "slot":slot, "value":value});
    let mut matches = lane.iter().enumerate().filter(|(_, r)| {
        r["what"] == "result"
            && r["why"] == "save"
            && r["outcome"] == "fulfilled"
            && r["record"] == record
    });
    let n = matches.next().map(|(i, _)| i + 1);
    assert!(matches.next().is_none());
    n
}

// One and Three are the only two votes at [2,0]. On Zero find the
// last row upstream of either vote, first downstream of both votes.
pub(super) fn bracket(lanes: &Lanes, from: usize, letter: &str) -> Vec<usize> {
    assert_eq!(vote(&lanes[2], 2, 0, OLD), None);
    let one = vote(&lanes[1], 2, 0, OLD).unwrap();
    let three = vote(&lanes[3], 2, 0, OLD).unwrap();
    let both = |cut: [usize; 6]| cut[1] >= one && cut[3] >= three;
    let a = past(lanes, 1, one);
    let b = past(lanes, 3, three);
    assert!(a[3] < three && b[1] < one);
    // The union of two closed cuts is closed. This smallest cut
    // containing both old votes stops at each vote on its own lane,
    // even in the film with no corresponding global prefix.
    let joint: [usize; 6] = std::array::from_fn(|i| a[i].max(b[i]));
    assert_eq!((joint[1], joint[3]), (one, three));
    let lower = joint[0];
    let upper = (1..=lanes[0].len())
        .find(|&at| both(past(lanes, 0, at)))
        .unwrap();
    let out = &lanes[0][lower - 1];
    let back = &lanes[0][upper - 1];
    assert_eq!(out["what"], "attempt");
    assert_eq!(out["to"], 3);
    assert_eq!(out["message"]["type"], "accept");
    assert_eq!(out["message"]["ballot"], json!([2, 0]));
    assert_eq!(back["what"], "arrive");
    assert_eq!(back["from"], from);
    assert_eq!(back["message"]["type"], letter);
    // Positive evidence: in these lanes EVERY vote for the new slot
    // has a corresponding vote for the carried slot earlier on its
    // own machine. Now which of those carried votes follow BOTH old votes?
    let mut downstream = vec![];
    for voter in 1..=3 {
        let lane = &lanes[voter];
        let carried = vote(lane, 3, 0, OLD).unwrap();
        assert!(carried < vote(lane, 3, 1, NEW).unwrap());
        if both(past(lanes, voter, carried)) {
            downstream.push(voter);
        }
    }
    println!("Smallest [2,0] cut: {joint:?}");
    println!(
        "Zero: {lower} attempt Accept to Three ... {upper} arrival of {letter} from {from}; [3,0] voters downstream of both: {downstream:?}"
    );
    downstream
}
