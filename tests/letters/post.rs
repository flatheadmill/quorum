//! Two complete sources, reordered letters, no invention or duplication.
//! Every receipt needs a distinct origin. Not every send needs a receipt.
use quorum::{Result, projection::Tape, release, scenarios, tape};
use serde_json::Value;
use std::{fs, io, path::Path};

pub fn write(dir: &Path, film: &str) -> Result<[Vec<u8>; 2]> {
    let s = scenarios::capture(film, Box::new(io::sink()))?;
    let t = Tape::read(&tape::encode(s.rows()))?;
    for spec in &t.projection.header.unwrap().nodes {
        if spec.node.0 > 1 {
            continue;
        }
        let path = dir.join(spec.node.0.to_string());
        let inputs = t
            .rows
            .iter()
            .filter(|r| r.what == "dispatch" && r.fields["to"] == spec.node.0)
            .map(tape::Event::timed_input)
            .collect::<Result<Vec<_>>>()?;
        release::create(&path, film, spec)?;
        release::run(&path, film, spec, &inputs, io::sink(), |_, _| Ok(()))?;
    }
    Ok([
        fs::read(dir.join("0")).unwrap(),
        fs::read(dir.join("1")).unwrap(),
    ])
}

// Positions in one journal, not the ids needed for local replay.
struct Letter {
    from: usize,
    pos: usize,
    payload: Value,
}
#[derive(Clone, Copy, Debug)]
struct Crossing {
    from: usize,
    send: usize,
    receipt: usize,
}

fn possible(edges: &[Crossing]) -> bool {
    // On two lanes any cycle has a pair of opposed crossings
    // that already form a cycle. Take its last send on lane zero:
    // the next crossing back must land no later than that send.
    !edges.iter().any(|a| {
        edges
            .iter()
            .any(|b| a.from != b.from && a.receipt <= b.send && b.receipt <= a.send)
    })
}

// Read each file up to the next receipt whose sender hasn't got
// that far yet. A stalled pair of readers can't finish this join.
fn can_read(edges: &[Crossing]) -> bool {
    let mut next = [0, 0];
    loop {
        let before = next;
        for lane in 0..2 {
            next[lane] = edges
                .iter()
                .filter(|e| e.from != lane && e.send >= next[e.from])
                .map(|e| e.receipt)
                .min()
                .unwrap_or(usize::MAX);
        }
        if next == before {
            return next == [usize::MAX; 2];
        }
    }
}

// The first j receipts of a kind need j distinct origins. The jth
// attempt must therefore precede the jth receipt, even on a road
// that reorders letters. Reserve any proposed match, then pair the
// rest in order. If those forced precedences work, this very pairing
// is a witness. This is not a rule for arbitrary candidate lists.
fn rank(options: &[Vec<Crossing>], pin: Option<(usize, usize)>) -> bool {
    let mut used = vec![];
    if let Some((i, j)) = pin {
        used.push(options[i][j]);
    }
    for (i, choices) in options.iter().enumerate() {
        if pin.is_some_and(|(k, _)| k == i) {
            continue;
        }
        let Some(&edge) = choices
            .iter()
            .find(|c| !used.iter().any(|e| e.from == c.from && e.send == c.send))
        else {
            return false;
        };
        used.push(edge);
    }
    possible(&used)
}

#[derive(Default)]
struct Count {
    tried: usize,
    passed: usize,
    witnessed: Vec<Vec<bool>>,
}
fn try_all(options: &[Vec<Crossing>], picks: &mut Vec<Crossing>, count: &mut Count) {
    let Some(choices) = options.get(picks.len()) else {
        count.tried += 1;
        let readable = can_read(picks);
        assert_eq!(readable, possible(picks));
        if readable {
            count.passed += 1;
            for (i, e) in picks.iter().enumerate() {
                let j = options[i].iter().position(|c| c.send == e.send).unwrap();
                count.witnessed[i][j] = true;
            }
        }
        return;
    };
    for &edge in choices {
        if picks
            .iter()
            .any(|e| e.from == edge.from && e.send == edge.send)
        {
            continue;
        }
        picks.push(edge);
        try_all(options, picks, count);
        picks.pop();
    }
}

pub struct Reading {
    pub visible: (usize, usize),
    // Can we omit the sole open Send? (no copies, copies allowed)
    pub without: Option<(bool, bool)>,
}

// Both prefixes are from the same fixture. The matcher gets neither
// the simulator's delivery list nor the relay's chosen identities.
pub fn read(pair: &[Vec<u8>; 2]) -> Result<Reading> {
    let mut sends = vec![];
    let mut receipts = vec![];
    let mut open = vec![];
    let mut lengths = [0; 2];
    for (lane, len) in lengths.iter_mut().enumerate() {
        let bytes = &pair[lane];
        let report = release::check(bytes)?;
        for (pos, r) in tape::decode(bytes)?.into_iter().enumerate() {
            *len = pos + 1;
            if r.what == "attempt" && r.why == "send" && r.fields["to"] == 1 - lane {
                if report.open_attempts.iter().any(|id| {
                    r.fields["incarnation"] == id.incarnation.0
                        && r.fields["parent_input_id"] == id.input_id.0
                        && r.fields["index"] == id.index
                }) {
                    open.push((lane, pos));
                }
                sends.push(Letter {
                    from: lane,
                    pos,
                    payload: r.get("message")?,
                });
            } else if r.what == "dispatch" && r.why == "message" && r.fields["from"] == 1 - lane {
                receipts.push(Letter {
                    from: 1 - lane,
                    pos,
                    payload: r.get("message")?,
                });
            }
        }
    }
    let options: Vec<Vec<_>> = receipts
        .iter()
        .map(|r| {
            sends
                .iter()
                .filter(|s| s.from == r.from && s.payload == r.payload)
                .map(|s| Crossing {
                    from: s.from,
                    send: s.pos,
                    receipt: r.pos,
                })
                .collect()
        })
        .collect();
    let mut without = None;
    for (sender, position) in open {
        // An unseen suffix gets every benefit of the doubt, even
        // permission to invent a letter the protocol couldn't write.
        let fits = |omit: bool, copies: bool| {
            let mut free = options.clone();
            for (i, v) in free.iter_mut().enumerate() {
                let r = &receipts[i];
                if omit {
                    v.retain(|c| c.from != sender || c.send != position)
                }
                v.push(Crossing {
                    from: r.from,
                    send: lengths[r.from] + i,
                    receipt: r.pos,
                });
            }
            if copies {
                // Reuse the earliest compatible origin as often as needed.
                possible(&free.iter().map(|v| v[0]).collect::<Vec<_>>())
            } else {
                rank(&free, None)
            }
        };
        if !fits(false, false) {
            return Err("inconsistent prefixes under no-copy rule".into());
        }
        assert!(
            without
                .replace((fits(true, false), fits(true, true)))
                .is_none()
        );
        println!(
            "desk {sender} line {}: order permits omitting the open attempt? no copies: {}, copies: {}",
            position + 1,
            fits(true, false),
            fits(true, true)
        );
    }
    let mut count = Count {
        witnessed: options.iter().map(|v| vec![false; v.len()]).collect(),
        ..Count::default()
    };
    try_all(&options, &mut vec![], &mut count);
    assert_eq!(rank(&options, None), count.passed > 0);
    if count.tried == 0 {
        println!("No covering match using only visible origins.");
    } else {
        println!(
            "{} sends, {} receipts, {}/{} acyclic using visible origins only",
            sends.len(),
            receipts.len(),
            count.passed,
            count.tried
        );
    }
    for (i, v) in options.iter().enumerate() {
        for j in 0..v.len() {
            assert_eq!(rank(&options, Some((i, j))), count.witnessed[i][j])
        }
        if v.len() > 1 {
            println!(
                "desk {} line {}: {:?} -> {:?}",
                1 - v[0].from,
                v[0].receipt + 1,
                v.iter().map(|e| e.send + 1).collect::<Vec<_>>(),
                v.iter()
                    .enumerate()
                    .filter_map(|(j, e)| count.witnessed[i][j].then_some(e.send + 1))
                    .collect::<Vec<_>>()
            );
        }
    }
    Ok(Reading {
        visible: (count.passed, count.tried),
        without,
    })
}
