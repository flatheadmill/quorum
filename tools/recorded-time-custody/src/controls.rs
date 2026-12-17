//! Foreign inputs stay foreign. Ordinary, paired, unsupported and off-script
//! are different experiments even where the retained tape bytes coincide.
use super::*;
use quorum::{progress, timed_paxos_account};

struct Control<'a> {
    source: &'a str,
    name: &'a str,
    hash: &'a str,
    layer: &'a str,
    verdict: &'a str,
    fault: &'a str,
    delta: &'a str,
}
impl Control<'_> {
    fn key(&self) -> String {
        format!("control/{}/{}", self.source, self.name)
    }
    fn grade(&self) -> String {
        format!("{}/{}", self.source, self.layer)
    }
    fn path(&self, g: &Gate) -> PathBuf {
        g.bundles
            .get(self.source)
            .cloned()
            .unwrap_or_else(|| g.work.join(self.source))
            .join(self.name)
    }
}
fn inventory() -> R<Vec<Control<'static>>> {
    let mut list = vec![];
    for l in include_str!("../controls.tsv").lines() {
        let cols: Vec<_> = l.split('\t').collect();
        let [source, name, hash, layer, verdict, fault, delta] = cols[..] else {
            return Err("bad control row".into());
        };
        seal::relative(name)?;
        require!(seal::hash_text(hash), "missing control pin");
        list.push(Control {
            source,
            name,
            hash,
            layer,
            verdict,
            fault,
            delta,
        });
    }
    require!(list.len() == 465, "wrong control count");
    Ok(list)
}

// Check the table against the post-fix regrades, not a newly captured
// report. Earlier censuses only attest the columns they actually recorded.
fn archive(g: &Gate, c: &Control) -> R<Option<String>> {
    let (source, file) = match c.source {
        "hostile-ch" => ("ch", "pair-census.jsonl"),
        "hostile-i" => ("i", "variants-frozen.jsonl"),
        "hostile-t" => ("T", "controls.log"),
        "i" => ("I", "after.json"),
        "t" => ("T", "after.json"),
        "y" => ("Y", "after.jsonl"),
        "hostile-h" if c.name.starts_with("tapes/declared/") => ("H", "challenge-after.log"),
        "hostile-hr" => ("H", "pairs-after.log"),
        "e" => ("E", "challenge.log"),
        "er" => ("E", "pairs-after.log"),
        "ec" => ("E", "forks.log"),
        _ => return Ok(None),
    };
    if c.layer == "unsupported" {
        return Ok(None);
    }
    let p = g.bundle(source).join(file);
    let name = c.name.rsplit('/').next().unwrap();
    let variant = name.split('.').next().unwrap();
    let data = fs::read_to_string(&p)?;
    if file.ends_with(".log") {
        let key = match c.source {
            "hostile-t" => c.name,
            "ec" | "er" => variant,
            _ => name,
        };
        let mut rows = data
            .lines()
            .map(|s| s.split_whitespace().collect::<Vec<_>>())
            .filter(|f| {
                f.first() == Some(&key) && (file != "pairs-after.log" || f.get(1) == Some(&"alone"))
            });
        let row = rows.next().ok_or("no disposition")?;
        require!(rows.next().is_none(), "ambiguous disposition");
        let (verdict, fault) = match c.source {
            "hostile-t" => {
                require!(row[1] == c.delta, "wrong Return delta");
                (row[2], None)
            }
            "hostile-h" => (row[1], row.last().copied()),
            "hostile-hr" | "er" => (row[2], Some(row[6])),
            "e" => (row[1], Some(row[3])),
            "ec" => (row[3], None),
            _ => return Err("unrecognized regrade".into()),
        };
        require!(verdict == c.verdict, "wrong archived verdict");
        if let Some(line) = fault
            && c.fault != "preopening"
        {
            require!(
                line == c.fault || (line == "None" && c.fault == "none"),
                "wrong archived line"
            );
        }
    } else if c.source != "hostile-ch" && c.source != "hostile-i" {
        let rows: Vec<V> = if c.source == "y" {
            data.lines()
                .map(serde_json::from_str)
                .collect::<Result<_, _>>()?
        } else {
            serde_json::from_str(&data)?
        };
        let mut rows = rows.iter().filter(|v| match c.source {
            "i" => v["mode"] == "alone" && v["tape"] == name,
            "t" => v["grade"] == "alone" && v["tape"] == name,
            _ => v["grade"] == "alone" && v["variant"] == variant,
        });
        let row = rows.next().ok_or("absent standalone grade")?;
        require!(
            rows.next().is_none() && row["verdict"] == c.verdict,
            "wrong standalone grade"
        );
        if c.source == "i" {
            require!(
                row["result"] == "not_established" && c.fault == "present",
                "wrong Immediate grade"
            );
        } else {
            require!(
                row["fault"]
                    .as_u64()
                    .map(|n| n.to_string())
                    .as_deref()
                    .unwrap_or("none")
                    == c.fault,
                "archived line differs"
            );
        }
    }
    Ok(Some(format!("{source}/{file}")))
}

fn censuses(g: &Gate, list: &[Control]) -> R<()> {
    for (group, alias, file) in [
        ("hostile-ch", "ch", "pair-census.jsonl"),
        ("hostile-i", "i", "variants-frozen.jsonl"),
        ("hostile-t", "t", "variants-declared.jsonl"),
    ] {
        let mut kept = BTreeMap::new();
        for line in fs::read_to_string(g.bundle(alias).join(file))?.lines() {
            let r: V = serde_json::from_str(line)?;
            if group == "hostile-ch" && r["seed"].is_null() {
                let name = format!(
                    "paired.{}.{}.jsonl",
                    field(&r, "variant")?,
                    field(&r, "id")?
                );
                require!(
                    kept.insert(name, r).is_none(),
                    "duplicate Churn census pair"
                );
            } else if let Some(name) = r["kept"].as_str() {
                require!(
                    kept.insert(name.to_owned(), r).is_none(),
                    "duplicate census name"
                );
            }
        }
        for c in list
            .iter()
            .filter(|c| c.source == group && c.layer != "unsupported")
        {
            let name = c.name.rsplit('/').next().unwrap();
            let r = kept
                .get(name)
                .ok_or_else(|| format!("not retained {name}"))?;
            require!(
                r["changed"] == (c.delta == "changed")
                    && r["alone_fault"] == (c.fault == "present"),
                "wrong body or fault {name}"
            );
            if group == "hostile-i" {
                // The reviewed correction changed only the old top verdict
                // outcome_miss to not_established on account failure.
                let v = if r["alone_verdict"] == "outcome_miss" {
                    "not_established"
                } else {
                    field(r, "alone_verdict")?
                };
                require!(
                    v == c.verdict && r["alone"] == if v == "diagnostic" { c.fault } else { v },
                    "wrong diagnostic census {name}"
                );
            } else {
                require!(r["alone"] == c.verdict, "wrong census verdict {name}");
            }
        }
    }
    Ok(())
}

fn closure(g: &Gate, list: &[Control]) -> R<()> {
    let mut actual = BTreeSet::new();
    for name in [
        "W",
        "Y",
        "H",
        "E",
        "f",
        "ch",
        "i",
        "t",
        "y",
        "e",
        "er",
        "ec",
        "hostile-ch",
        "hostile-i",
        "hostile-t",
        "hostile-h",
        "hostile-hr",
        "bad",
        "probes",
        "edits",
        "bridge-edits",
    ] {
        let root = g
            .bundles
            .get(name)
            .cloned()
            .unwrap_or_else(|| g.work.join(name));
        let roots: &[&str] = match name {
            "W" => &["challenge/tapes"],
            "Y" | "H" => &["controls", "boundaries"],
            "E" => &["controls"],
            "f" | "ch" | "i" | "t" | "y" | "e" | "er" | "ec" => &["tapes"],
            _ => &[""],
        };
        for prefix in roots {
            for file in seal::files(&root.join(prefix))?
                .into_iter()
                .filter(|s| s.ends_with(".jsonl"))
            {
                actual.insert((name.to_string(), Path::new(prefix).join(file)));
            }
        }
    }
    let mut expected = BTreeSet::new();
    for c in list {
        expected.insert((c.source.to_owned(), PathBuf::from(c.name)));
        if c.source == "bridge-edits" {
            expected.insert((
                c.source.to_owned(),
                PathBuf::from(c.name.replace(".old.jsonl", ".timed.jsonl")),
            ));
        }
    }
    require!(
        actual == expected,
        "unaccounted control {:?}",
        actual.symmetric_difference(&expected).next()
    );
    Ok(())
}
pub fn plan(g: &mut Gate) -> R<()> {
    let list = inventory()?;
    closure(g, &list)?;
    censuses(g, &list)?;
    for c in list {
        g.expect(c.key(), c.grade())?;
    }
    for name in ["early-tick", "wrong-phase", "redundant", "one-later"] {
        g.expect(format!("variant/{name}"), "Bridge/controls".into())?;
    }
    Ok(())
}
pub fn unsupported(r: quorum::Result<V>, a: quorum::Result<V>) -> R<()> {
    for obs in [r, a] {
        let e = obs.err().ok_or("accepted undeclared header")?;
        require!(
            e == "not the declared timed Paxos configuration",
            "unexpected refusal: {e}"
        );
    }
    Ok(())
}
fn compare_body(g: &Gate, c: &Control, bytes: &[u8], t: &Tape) -> R<()> {
    let dir = match c.source {
        "hostile-ch" => "Ch",
        "i" | "hostile-i" => "I",
        "t" | "hostile-t" => "T",
        _ => return Err("no delta reference".into()),
    };
    let id = &t.projection.header.as_ref().ok_or("no header")?.scenario;
    require!(
        c.name.ends_with(&format!("{id}.jsonl")),
        "mislabeled control"
    );
    let original = fs::read(g.work.join(dir).join("runs").join(format!("{id}.jsonl")))?;
    let body = |b: &[u8]| b.iter().position(|x| *x == b'\n').ok_or("missing header");
    let same = bytes[body(bytes)?..] == original[body(&original)?..];
    require!(
        c.delta == if same { "same" } else { "changed" },
        "wrong control delta"
    );
    Ok(())
}
fn ordinary(c: &Control, r: &V, a: &V) -> R<()> {
    require!(
        r["verdict"] == c.verdict,
        "{} instead of {}",
        r["verdict"],
        c.verdict
    );
    if c.layer == "trace" {
        let failures = r["trace"]["failures"]
            .as_array()
            .ok_or("no trace failures")?;
        require!(
            failures
                .iter()
                .any(|f| f["reason"] == c.fault || f.get(c.fault).is_some()),
            "missing {}",
            c.fault
        );
        return Ok(());
    }
    let f = a["facts"].get("fault").ok_or("no account fault field")?;
    let observed = if c.name.contains("/recommit.") && r["setup"]["status"] == "not_established" {
        if c.name.starts_with("tapes/declared/") || c.source == "hostile-hr" {
            "preopening"
        } else {
            "off-preopening"
        }
    } else if c.source == "hostile-h" && !c.name.starts_with("tapes/declared/") {
        require!(
            r["setup"]["status"] == "setup_not_reached",
            "off-script setup credited"
        );
        "off-setup"
    } else if !f.is_null() {
        "ordinary-account"
    } else if r["verdict"] == "diagnostic" {
        "diagnostic"
    } else if matches!(field(r, "verdict")?, "satisfied" | "supplement_verified") {
        "unchanged"
    } else {
        "reader"
    };
    require!(observed == c.layer, "wrong layer: {observed}");
    if matches!(observed, "diagnostic" | "unchanged") {
        require!(c.delta == "same", "unexplained credit");
    }
    if observed == "reader" {
        if c.source == "ec" {
            let failed = c.verdict == "no_conclusion";
            require!(
                r["setup"]["status"] == "setup_not_reached"
                    && r["setup"]["matched"] == false
                    && r["premises"]["status"] == if failed { "failed" } else { "established" }
                    && r["open_work"]["status"]
                        == if failed { "not_established" } else { "pending" },
                "wrong client fork"
            );
            if failed {
                require!(
                    r["premises"]["failures"][0]["kind"] == "continuity",
                    "wrong client failure"
                );
            }
        } else {
            let reconstruction = &r["trace"]["reconstruction"];
            require!(
                c.name.contains("restore_allows_own_max")
                    && r["setup"]["status"] == "established"
                    && r["premises"]["status"] == "established"
                    && r["trace"]["status"] == "missed"
                    && reconstruction["own_maximum"] == true
                    && reconstruction["failed"] == false
                    && reconstruction["checked"] == false,
                "wrong reconstruction failure"
            );
        }
    }
    let correct = match c.fault {
        "-" => true,
        "none" => f.is_null(),
        "present" => f["line"].is_number(),
        "hit" | "miss" => native::diagnostic(r, a)? == c.fault,
        "preopening" => {
            r["verdict"] == "not_established"
                && c.name.contains("/recommit.")
                && f["line"].is_number()
        }
        n => f["line"] == n.parse::<u64>()?,
    };
    require!(correct, "wrong fault {} expected {}", f["line"], c.fault);
    Ok(())
}
fn check(g: &Gate, c: &Control, d: &Path) -> R<V> {
    let p = c.path(g);
    let bytes = fs::read(&p)?;
    require!(hex(&bytes) == c.hash, "wrong saved control");
    let t = Tape::read(&bytes)?;
    let b = p.file_stem().unwrap().to_str().unwrap();
    if c.delta != "-" {
        compare_body(g, c, &bytes, &t)?;
    }
    match c.layer {
        "projection" => {
            require!(c.source == "W", "illegal projection-only demotion");
            return Ok(t.projection.summary());
        }
        "off-opening" => {
            require!(
                c.source == "hostile-h" && c.name.starts_with("tapes/client3-40/"),
                "wrong off-script input"
            );
            let a = timed_paxos_account::examine(&t)?;
            save(&d.join("account.json"), &a)?;
            require!(a["source_sha256"] == t.sha256, "wrong account input");
            let reason = progress::examine(&t)
                .err()
                .ok_or("credited wrong opening")?;
            require!(
                reason == "wrong timed Paxos opening or digest",
                "unexpected refusal: {reason}"
            );
            return Ok(json!({"opening_refusal":reason}));
        }
        "unsupported" => {
            unsupported(progress::examine(&t), timed_paxos_account::examine(&t))?;
            return Ok(json!("undeclared configuration only"));
        }
        "paired-projection" => {
            let other = fs::read(p.with_file_name(format!(
                "{}.timed.jsonl",
                b.strip_suffix(".old").ok_or("missing old tape")?
            )))?;
            // bridge::compare requires native strict replay. Never reheader these.
            let timed = Tape::read(&other)?;
            return Ok(
                json!({"timed":timed.sha256,"left":t.projection.summary(),"right":timed.projection.summary()}),
            );
        }
        _ => (),
    }
    if c.fault == "preopening" {
        require!(
            t.projection.interval.is_none() && t.projection.tail() == "refused",
            "expected refusal before opening"
        );
    }
    let r = progress::examine(&t)?;
    save(&d.join("progress.json"), &r)?;
    require!(r["source_sha256"] == t.sha256, "wrong reader input");
    match c.layer {
        "trace" => ordinary(c, &r, &V::Null)?,
        "full-report" | "boundary" => {
            let expected = match c.source {
                "f" => read(&g.bundle("F").join(format!("{b}.progress.json")))?,
                "edits" => read(&g.bundle("Jdg").join("rejudged.json"))?[b]["revised"].clone(),
                "probes" => read(&p.with_file_name("report.json"))?,
                "H" | "Y" => read(&p.with_extension("after.json"))?,
                _ => return Err("wrong control source".into()),
            };
            require!(expected == r, "changed progress report");
        }
        "isolated" | "reader" | "ordinary-account" | "preopening" | "off-setup"
        | "off-preopening" | "diagnostic" | "unchanged" => {
            let a = timed_paxos_account::examine(&t)?;
            save(&d.join("account.json"), &a)?;
            require!(a["source_sha256"] == t.sha256, "wrong account input");
            if c.layer == "isolated" {
                let prefix = native::prefixes(&t)?;
                save(&d.join("prefixes.json"), &prefix)?;
                for (file, v) in [("account", &a), ("progress", &r), ("prefixes", &prefix)] {
                    require!(
                        read(&p.with_file_name(format!("{file}.json")))? == *v,
                        "changed {file} report"
                    );
                }
            } else {
                ordinary(c, &r, &a)?;
            }
        }
        _ => return Err("unknown control layer".into()),
    }
    let receipt = archive(g, c)?;
    Ok(json!({"verdict":r["verdict"],"reason":c.fault,"body":c.delta,"disposition":receipt}))
}
pub fn run(g: &mut Gate) -> R<()> {
    for c in inventory()? {
        let key = c.key();
        // Different prefixes also on case-insensitive volumes (e vs E).
        let d = g.artifact(&format!("controls/{}/{}/{}", c.layer, c.source, c.name))?;
        let v = check(g, &c, &d).map_err(|e| format!("{key}: {e}"))?;
        g.finish(
            &key,
            &c.grade(),
            json!({"tape":c.hash,"observation":v,"artifacts":d.strip_prefix(&g.out)?}),
        )?;
    }
    variants(g)
}

// Reproduce the four single-edit bridge refusals. controls.json (not
// whatever the new build emits) supplies the exact scenario and reason.
fn variants(g: &mut Gate) -> R<()> {
    let controls = read(&g.bundle("Bridge").join("controls.json"))?;
    let cases = controls.as_array().ok_or("bridge controls")?;
    require!(cases.len() == 4, "wrong bridge negatives");
    for c in cases {
        let name = field(c, "name")?;
        let (before, after) = match name {
            "early-tick" => (
                "Event::Start => (),",
                "Event::Start => self.node.receive(ctx, &Input::Tick { input_id, to }),",
            ),
            "wrong-phase" => (
                "let remainder = now.checked_rem(self.interval)?;",
                "let remainder = if matches!(input.event, Event::Start) && self.interval!=0 { 0 } else { now.checked_rem(self.interval)? };",
            ),
            "redundant" => (
                ".receive(ctx, &Input::Message { input_id, envelope });\n                return None;",
                ".receive(ctx, &Input::Message { input_id, envelope });\n                if self.interval==0 || input.observed_at.0.is_multiple_of(self.interval) { return None; }",
            ),
            "one-later" => (
                "sim.arm_crash(NodeId(0), sim.next_input_id(), completed)?;",
                "sim.arm_crash(NodeId(0), sim.next_input_id(), completed + usize::from(sim.rows()[0].fields[\"schema\"] == 3))?;",
            ),
            _ => return Err("unknown bridge control".into()),
        };
        let key = format!("variant/{name}");
        let d = g.artifact(&key)?;
        let root = g.work.join(name);
        output(
            Command::new("git")
                .args(["clone", "--no-hardlinks", "--no-checkout", "--quiet"])
                .arg(&g.root)
                .arg(&root),
        )?;
        git(&root, &["checkout", "--quiet", "--detach", &g.revision])?;
        let path = format!("src/{}", field(c, "file")?);
        let p = root.join(&path);
        let s = fs::read_to_string(&p)?;
        require!(s.matches(before).count() == 1, "ambiguous variant {name}");
        // The later public-crate visibility of lift is the only difference
        // from the reviewed bridge file. Verify the historical edited-file
        // digest separately; never build a visibility-reverted candidate.
        let edited = s.replace(before, after);
        let historical = if path == "src/bridge.rs" {
            require!(
                edited.matches("pub(crate) fn lift(").count() == 1,
                "bridge visibility changed"
            );
            edited.replacen("pub(crate) fn lift(", "fn lift(", 1)
        } else {
            edited.clone()
        };
        require!(
            hex(historical.as_bytes()) == c["sha256"],
            "wrong archived edit {name}"
        );
        fs::write(&p, &edited)?;
        save(
            &d.join("source.json"),
            &json!({"archived":c["sha256"],"edited":file_hash(&p)?}),
        )?;
        require!(
            git(&root, &["diff", "--name-only"])? == path,
            "unrelated variant edit"
        );
        fs::write(d.join("edit.diff"), git(&root, &["diff"])?)?;
        let x = Command::new("cargo")
            .current_dir(&root)
            .args(["build", "--offline", "--locked", "--bin", "quorum"])
            .output()?;
        fs::write(d.join("build.log"), x.stderr)?;
        require!(x.status.success(), "failed variant {name}");
        let q = root.join("target/debug/quorum");
        let dest = root.join("rejected");
        let x = Command::new(&q)
            .current_dir(&root)
            .args(["bridge-capture", field(c, "scenario")?])
            .arg(&dest)
            .output()?;
        fs::write(d.join("stderr"), &x.stderr)?;
        fs::write(d.join("stdout"), &x.stdout)?;
        require!(
            x.status.code() == Some(1)
                && x.stdout.is_empty()
                && !dest.exists()
                && x.stderr == format!("{}\n", field(c, "reason")?).as_bytes(),
            "wrong variant disposition {name}"
        );
        g.finish(
            &key,
            "Bridge/controls",
            json!({"binary":file_hash(&q)?,"source":seal::source(&root)?,"reason":c["reason"]}),
        )?;
    }
    Ok(())
}

#[test]
fn right_verdict_wrong_fault_or_wrong_layer_is_not_a_match() -> R<()> {
    let list = inventory()?;
    let c = list
        .iter()
        .find(|c| c.source == "y" && c.name.contains("five_mute"))
        .unwrap();
    let report = json!({"verdict":"supplement_miss"});
    let a = |fault: V| json!({"facts":{"fault":fault}});
    ordinary(c, &report, &a(json!({"line":103})))?;
    for fault in [json!({"line":104}), V::Null] {
        assert!(ordinary(c, &report, &a(fault)).is_err());
    }
    let off = list.iter().find(|c| c.layer == "off-setup").unwrap();
    assert!(ordinary(off, &json!({"verdict":"supplement_verified"}), &a(V::Null)).is_err());
    Ok(())
}
