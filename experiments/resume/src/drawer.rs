//! What if the historian could ask every process, even after a restart?
//! These are read-only reconstructions, not six new crashes on the tape.
use super::*;

fn rebuild(room: &Room, end: usize) -> Vec<V> {
    let t = &room.tape;
    let mut disks: [Vec<V>; 6] = Default::default();
    for r in &t.rows[..end] {
        if r.what == "result" && r.why == "save" && r.fields["outcome"] == "fulfilled" {
            disks[r.fields["node"].as_u64().unwrap() as usize].push(r.fields["record"].clone());
        }
    }
    let specs = &t.projection.header.as_ref().unwrap().nodes;
    assert_eq!(specs.len(), 6);
    specs
        .iter()
        .enumerate()
        .map(|(id, s)| {
            assert_eq!(s.node, NodeId(id as i32));
            glass::MultiPaxosNode::restore(
                s.node,
                serde_json::from_value(s.config.clone()).unwrap(),
                &disks[id],
            )
            .unwrap()
            .portrait()
        })
        .collect()
}

fn living(t: &Tape) -> Vec<Option<V>> {
    (0..6)
        .map(|id| {
            let last = t
                .rows
                .iter()
                .rev()
                .find(|r| {
                    matches!(r.what.as_str(), "spawn" | "recover" | "crash")
                        && r.fields["node"] == id
                })
                .unwrap();
            if last.what == "crash" {
                return None;
            }
            Life::read(t, id, last.get("incarnation").unwrap(), true)
                .states
                .pop()
        })
        .collect()
}

#[test]
fn what_would_a_restart_tell_us() {
    for late in [false, true] {
        let mut rooms = Vec::new();
        for two in [false, true] {
            for three in [false, true] {
                let r = Room::new(
                    None,
                    "drawer",
                    two,
                    Return::Four {
                        three_saved: three,
                        three_late: late,
                    },
                    Play::Serve,
                );
                assert_eq!(r.choice([2, 0], OLD).is_some(), two || three);
                rooms.push(r);
            }
        }
        let mut snapshots = vec![];
        for r in &rooms {
            let cuts: Vec<_> = r
                .tape
                .rows
                .iter()
                .enumerate()
                .filter(|(_, row)| {
                    let f = &row.fields;
                    row.what == "result"
                        && row.why == "save"
                        && f["outcome"] == "fulfilled"
                        && f["record"]
                            == json!({"record":"accepted","slot":0,"ballot":[3,0],"value":OLD})
                })
                .map(|(i, row)| (i, row.fields["node"].clone()))
                .collect();
            assert_eq!(
                json!(cuts.iter().map(|c| &c.1).collect::<Vec<_>>()),
                json!([1, 2, 3])
            );
            assert_eq!(r.choice([3, 0], OLD), Some(cuts[1].0 + 1));
            snapshots.push(
                [
                    cuts[0].0,
                    cuts[0].0 + 1,
                    cuts[1].0 + 1,
                    cuts[2].0 + 1,
                    r.tape.rows.len(),
                ]
                .map(|end| rebuild(r, end)),
            );
        }
        // The digits say whether voters 2 and 3 saved the old proposal.
        // Group by all six reconstructed nodes together, not by voter 3.
        let names = ["00", "01", "10", "11"];
        let stages = [
            ("before", "00 01 10 11"),
            ("one vote", "00 01 10 11"),
            ("majority", "00+10 01+11"),
            ("unanimous", "00+01+10+11"),
            ("end", "00+01+10+11"),
        ];
        for (phase, (label, expected)) in stages.into_iter().enumerate() {
            let mut groups: Vec<Vec<usize>> = vec![];
            for (i, s) in snapshots.iter().enumerate() {
                if let Some(group) = groups
                    .iter_mut()
                    .find(|g| snapshots[g[0]][phase] == s[phase])
                {
                    group.push(i);
                } else {
                    groups.push(vec![i]);
                }
            }
            let actual = groups
                .iter()
                .map(|g| g.iter().map(|&i| names[i]).collect::<Vec<_>>().join("+"))
                .collect::<Vec<_>>()
                .join(" ");
            println!("late={late} {label}: {actual}");
            assert_eq!(actual, expected);
        }
        let states: Vec<_> = rooms.iter().map(|room| living(&room.tape)).collect();
        assert!(
            states
                .iter()
                .all(|s| s[4].is_none() && s.iter().flatten().count() == 5)
        );
        assert!(states.iter().all(|s| s == &states[0]));
    }
}

#[path = "unopened.rs"]
mod unopened;
