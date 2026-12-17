//! The only sanctioned differences are the independently checked producer
//! tuple and the digests of the corresponding raw input bytes.
use super::*;
use inventory::Claims;
use quorum::{progress, projection::Projection, timed_paxos_account};

pub fn producer(g: &Gate, key: &str) -> R<V> {
    let text = fs::read_to_string(g.bundle("map").join("producers.tsv"))?;
    let row = text
        .lines()
        .find(|l| l.split('\t').next() == Some(key))
        .ok_or("unknown producer")?;
    let f = row.split('\t').collect::<Vec<_>>();
    Ok(
        json!({"crate_name":"quorum","version":"0.1.0","revision":f[2],"dirty":true,"source_sha256":f[4]}),
    )
}

pub fn same_body(old: &[u8], fresh: &[u8], from: &V, to: &V) -> R<()> {
    let split = |bytes: &[u8]| {
        bytes
            .iter()
            .position(|b| *b == b'\n')
            .ok_or("missing header")
    };
    let (a, rows) = old.split_at(split(old)?);
    let (b, current) = fresh.split_at(split(fresh)?);
    require!(
        rows == current,
        "changed tape body {} -> {}",
        hex(rows),
        hex(current)
    );
    let mut h: V = serde_json::from_slice(a)?;
    let new: V = serde_json::from_slice(b)?;
    require!(
        h["implementation"] == *from && new["implementation"] == *to,
        "producer or subject mismatch"
    );
    h["implementation"] = to.clone();
    require!(new == h, "changed header outside implementation");
    Ok(())
}

pub fn compare_report(
    mut old: V,
    new: &V,
    old_tape: &str,
    new_tape: &str,
    replayer: Option<(&V, &V)>,
) -> R<()> {
    require!(
        old["source_sha256"] == old_tape && new["source_sha256"] == new_tape,
        "wrong report input"
    );
    old["source_sha256"] = json!(new_tape);
    if let Some((a, b)) = replayer {
        require!(
            old["replay_implementation"] == *a && new["replay_implementation"] == *b,
            "wrong replay implementation"
        );
        old["replay_implementation"] = b.clone();
    }
    require!(old == *new, "non-identity change in report");
    Ok(())
}

pub fn prefixes(t: &Tape) -> R<V> {
    let mut p = Projection::default();
    let mut classes = BTreeMap::new();
    classes.insert(p.tail(), 1usize);
    for row in &t.rows {
        p.apply(row)?;
        *classes.entry(p.tail()).or_default() += 1;
    }
    require!(
        (p.finalized || p.tail() == "refused") && p.account() == t.projection.account(),
        "unsealed history"
    );
    Ok(json!({"source_sha256":t.sha256,"prefixes":t.rows.len()+1,"tail_classes":classes}))
}
pub fn strict(t: &Tape) -> R<V> {
    let r = if t.projection.header.as_ref().ok_or("no header")?.schema == quorum::time::SCHEMA {
        replay::timed(t, Mode::Strict, scenarios::timed_factory)?
    } else {
        replay::replay(t, Mode::Strict, scenarios::factory)?
    };
    require!(
        r.completed_answers == r.dispatched_inputs
            && r.uncertified_answers == 0
            && matches!(r.tail.as_str(), "finalized" | "refused")
            && r.tail == t.projection.tail(),
        "uncertified answers"
    );
    Ok(json!(r))
}
pub fn capture(name: &str) -> R<Vec<u8>> {
    let w = scenarios::capture(name, Box::new(std::io::sink()))?;
    w.check_projection()?;
    Ok(tape::encode(w.rows()))
}
pub fn cli_capture(q: &Path, id: &str) -> R<Vec<u8>> {
    let x = Command::new(q).arg(id).output()?;
    require!(
        x.status.success() && x.stderr.is_empty(),
        "failed CLI capture {id}"
    );
    Ok(x.stdout)
}
pub fn diagnostic(r: &V, a: &V) -> R<String> {
    require!(
        r["verdict"] == "diagnostic"
            && r["setup"]["status"] == "established"
            && r["premises"]["status"] == "established"
            && a["facts"].get("fault") == Some(&V::Null)
            && r["trace"].get("fault") == Some(&V::Null),
        "invalid diagnostic layer"
    );
    let result = field(&r["diagnostic"], "result")?;
    require!(matches!(result, "hit" | "miss"), "not a diagnostic");
    Ok(result.into())
}
fn keyfile(g: &Gate, s: &str, id: &str, kind: &str) -> PathBuf {
    match s {
        "R" => g.work.join("R").join(id).join(match kind {
            "tape" => "tape.jsonl".into(),
            "progress" => "report.json".into(),
            _ => format!("{kind}.json"),
        }),
        "W" => g.bundle("W").join(match kind {
            "tape" => format!("{id}.jsonl"),
            "strict" => format!("{id}-replay.json"),
            _ => format!("{id}-{kind}.json"),
        }),
        "Y" | "H" | "E" => {
            let mut p = g.bundle(s).join("native");
            if s != "Y" {
                p.push(id);
            }
            p.join(if kind == "tape" {
                format!("{id}.jsonl")
            } else {
                format!("{kind}.json")
            })
        }
        _ => {
            let p = if s == "F" {
                g.bundle(s).to_owned()
            } else {
                g.work.join(s).join("runs")
            };
            p.join(if kind == "tape" {
                format!("{id}.jsonl")
            } else {
                format!("{id}.{kind}.json")
            })
        }
    }
}

fn compare(
    g: &Gate,
    slot: &str,
    id: &str,
    c: Option<&inventory::Claim>,
    index: Option<&V>,
) -> R<(String, V)> {
    let dir = g.artifact(&format!("history/{id}/{slot}"))?;
    let old = fs::read(keyfile(g, slot, id, "tape"))?;
    let parent = producer(g, slot)?;
    let b = capture(id)?;
    fs::write(dir.join("tape.jsonl"), &b)?;
    let repeat = capture(id)?;
    require!(cli_capture(&g.q, id)? == b, "release CLI differs for {id}");
    if b != repeat {
        fs::write(dir.join("different.jsonl"), repeat)?;
        return Err("nondeterministic capture".into());
    }
    same_body(&old, &b, &parent, &g.identity)?;
    let a = hex(&old);
    let t = Tape::read(&b)?;
    require!(
        t.projection.header.as_ref().unwrap().scenario == id,
        "scenario substitution"
    );
    if let Some(v) = index {
        if slot == "R" {
            require!(v["files"]["tape.jsonl"] == a, "Raft tape index");
        } else {
            require!(
                v["tape"] == a && v["source"] == parent["source_sha256"],
                "Paxos tape index"
            );
        }
    }
    let check = |kind: &str, new: &V| -> R<()> {
        save(&dir.join(format!("{kind}.json")), new)?;
        let p = keyfile(g, slot, id, kind);
        let old = read(&p)?;
        if slot == "R" {
            let file = p.file_name().unwrap().to_str().unwrap();
            require!(
                index.unwrap()["files"][file] == file_hash(&p)?,
                "wrong Raft report slot"
            );
        }
        if kind == "projection" {
            require!(old == *new, "Wake projection");
            return Ok(());
        }
        compare_report(
            old,
            new,
            &a,
            &t.sha256,
            (kind == "strict").then_some((&parent, &g.identity)),
        )
        .map_err(|e| format!("{kind}: {e}").into())
    };
    check("strict", &strict(&t)?)?;
    check("prefixes", &prefixes(&t)?)?;
    let mut receipt = json!({"tape":t.sha256,"original":a,"rows":t.rows.len(),"prefixes":t.rows.len()+1,"repeat":"identical"});
    let Some(c) = c else {
        check("projection", &t.projection.summary())?;
        return Ok(("fixture".into(), receipt));
    };
    let r = progress::examine(&t)?;
    check("progress", &r)?;
    let marker = &t.rows[t.projection.interval.ok_or("no opening")? - 1];
    let digest = hex(c.line.as_bytes());
    require!(
        r["case"] == serde_json::from_str::<V>(&c.line)?
            && r["case_sha256"] == digest
            && marker.fields["case_sha256"] == digest
            && r["scope"] == c.scope,
        "case, scope or marker drift"
    );
    let mut verdict = field(&r, "verdict")?.to_owned();
    if id.starts_with("P.") {
        let account = timed_paxos_account::examine(&t)?;
        check("account", &account)?;
        if slot == "I" {
            verdict = diagnostic(&r, &account)?;
            let pair = id.replace("P.immediate.", "P.churn.");
            let item = index.ok_or("missing partner")?;
            require!(
                item["pair"] == pair && item["result"] == verdict,
                "diagnostic pair or result"
            );
            receipt["partner"] = json!(pair);
        }
    }
    receipt["case_sha256"] = json!(digest);
    receipt["verdict"] = r["verdict"].clone();
    receipt["outcome"] = json!(verdict);
    receipt["scope"] = json!(c.scope);
    Ok((verdict, receipt))
}

pub fn run(g: &mut Gate, claims: &Claims) -> R<()> {
    let mut tally = BTreeMap::<String, BTreeMap<String, usize>>::new();
    for slot in ["W", "F", "C", "S", "Ch", "I", "T", "Y", "H", "E", "R"] {
        let mut ledger = BTreeMap::new();
        let indexed = matches!(slot, "C" | "S" | "Ch" | "I" | "T" | "R");
        if indexed {
            let name = if slot == "R" {
                "index.jsonl"
            } else {
                "ledger.jsonl"
            };
            for (k, l) in inventory::rows(&fs::read_to_string(g.bundle(slot).join(name))?)? {
                ledger.insert(k, serde_json::from_str::<V>(&l)?);
            }
        }
        let ids = if slot == "W" {
            vec!["wake-custody", "wake-cuts"]
        } else {
            claims
                .iter()
                .filter(|(_, c)| c.source == slot)
                .map(|(id, _)| id.as_str())
                .collect()
        };
        eprintln!("{slot}: {} histories", ids.len());
        if indexed {
            require!(
                ledger.keys().map(String::as_str).eq(ids.iter().copied()),
                "wrong {slot} ledger"
            );
        }
        for id in ids {
            let c = claims.get(id);
            let (v, mut r) =
                compare(g, slot, id, c, ledger.get(id)).map_err(|e| format!("{slot} {id}: {e}"))?;
            if id == "P.orphan.0000" {
                let (_, overlap) = compare(g, "F", id, c, None)?;
                require!(overlap["tape"] == r["tape"], "orphan overlap");
                r["overlap_F"] = overlap;
            }
            if let Some(c) = c {
                *tally
                    .entry(c.family.clone())
                    .or_default()
                    .entry(v)
                    .or_default() += 1;
            }
            g.finish(&format!("history/{id}"), slot, r)?;
        }
    }
    save(&g.out.join("groups.json"), &json!(tally))?;
    for row in include_str!("../claims.tsv").lines() {
        let f = row.split('\t').collect::<Vec<_>>();
        let mut expected = BTreeMap::new();
        for item in f[4].split(',') {
            let (v, n) = item.split_once(':').unwrap_or((item, f[2]));
            expected.insert(v.to_string(), n.parse::<usize>()?);
        }
        require!(tally.get(f[1]) == Some(&expected), "{} group outcome", f[1]);
    }
    Ok(())
}
