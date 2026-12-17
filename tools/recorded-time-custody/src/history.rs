use super::*;
use native::{compare_report, same_body};

fn slots(g: &Gate) -> R<V> {
    read(&g.bundle("L").join("c24/manifest.json"))
}
fn oracle(g: &Gate) -> R<V> {
    read(&g.bundle("oracle").join("snapshot-inventory.json"))
}
fn old_inputs(g: &Gate) -> R<V> {
    read(&g.bundle("L").join("legacy.json"))
}

pub fn plan(g: &mut Gate) -> R<()> {
    let preserved = g.bundle("L");
    require!(
        fs::read(preserved.join("legacy.json"))? == fs::read(g.bundle("R").join("legacy.json"))?
            && file_hash(&preserved.join("c24/manifest.json"))?
                == "be78fa16a343329b7dd3adaf22f0e843980b652c946c35f6ac29565436bb730b"
            && file_hash(&preserved.join("c24/SHA256SUMS"))?
                == "267e622ee5eacf31e92bafefa71208c3c649a8e690a5f259f7f813874c0fae4d",
        "L does not match the original historical pins"
    );
    let old = old_inputs(g)?;
    let mut schemas = [0; 3];
    let mut inputs = BTreeSet::new();
    for c in old["cases"].as_array().ok_or("no legacy cases")? {
        let h = field(c, "sha256")?;
        require!(seal::hash_text(h), "bad old digest");
        let name = format!("{h}.tape");
        let p = g.bundle("L").join("inputs").join(&name);
        let b = fs::read(&p)?;
        let header: V = serde_json::from_slice(b.split(|x| *x == b'\n').next().unwrap())?;
        require!(
            hex(&b) == h && header["what"] == "header" && header["schema"] == c["schema"],
            "wrong historical input {h}"
        );
        let schema = c["schema"].as_u64().ok_or("no schema")?;
        require!(matches!(schema, 1 | 2), "bad old schema");
        schemas[schema as usize] += 1;
        inputs.insert(name);
        g.expect(format!("legacy/{h}"), format!("schema-{schema}"))?;
    }
    require!(
        schemas == [0, 295, 126] && inputs == seal::files(&g.bundle("L").join("inputs"))?,
        "old inventory changed"
    );
    let expected = slots(g)?;
    require!(
        expected["implementation"] == old["baseline"],
        "wrong historical build"
    );
    let root = g.work.join("legacy");
    let pinned = g.bundle("L").join("c24");
    let files = seal::closed(&root, &file_hash(&pinned.join("SHA256SUMS"))?)?;
    require!(
        files.len() == 4392 && read(&root.join("manifest.json"))? == expected,
        "c24 closure"
    );
    let slots = expected["tapes"].as_array().ok_or("no slots")?;
    let mut digests = BTreeSet::new();
    for c in slots {
        let path = field(c, "path")?;
        let h = field(c, "source_sha256")?;
        require!(
            files.contains(path) && file_hash(&root.join(path))? == h,
            "wrong c24 role"
        );
        digests.insert(h);
        g.expect(format!("c24/{path}"), h.into())?;
    }
    require!(slots.len() == 124 && digests.len() == 119, "c24 overlap");
    let index = oracle(g)?;
    for (group, n) in [("account_cases", 218), ("duel_cases", 7)] {
        let cases = index[group].as_array().ok_or("old oracle inventory")?;
        require!(cases.len() == n, "wrong {group}");
        for (i, c) in cases.iter().enumerate() {
            g.expect(format!("oracle/{group}/{i:03}"), field(c, "input")?.into())?;
        }
    }
    Ok(())
}

// The original oracle hashes Python's sorted, comma-space diagnostic object.
// Only this flat seven-field report used that representation.
pub(super) fn diagnostic(stdout: &[u8], identity: &V) -> R<String> {
    let mut data: V = serde_json::from_slice(stdout)?;
    let fields = data.as_object_mut().ok_or("invalid diagnostic")?;
    require!(
        fields.remove("replay_implementation").as_ref() == Some(identity),
        "stale diagnostic replayer"
    );
    let mut items = vec![];
    for (k, v) in fields {
        require!(
            v.is_u64() || v.as_str().is_some_and(str::is_ascii),
            "non-scalar diagnostic"
        );
        items.push(format!("{}: {v}", json!(k)));
    }
    Ok(hex(format!("{{{}}}", items.join(", ")).as_bytes()))
}

pub fn legacy(g: &mut Gate) -> R<()> {
    eprintln!("legacy: 421 inputs, 124 c24 roles and 450 complete reports");
    for c in old_inputs(g)?["cases"].as_array().unwrap() {
        let h = field(c, "sha256")?;
        let key = format!("legacy/{h}");
        let d = g.artifact(&key)?;
        let p = g.bundle("L").join("inputs").join(format!("{h}.tape"));
        let mut facts = json!({});
        for cmd in ["inspect", "diagnose"] {
            let x = Command::new(&g.q).arg(cmd).arg(&p).output()?;
            fs::write(d.join(format!("{cmd}.stdout")), &x.stdout)?;
            fs::write(d.join(format!("{cmd}.stderr")), &x.stderr)?;
            let sha = if cmd == "diagnose" && x.status.success() {
                diagnostic(&x.stdout, &g.identity)?
            } else {
                hex(&x.stdout)
            };
            facts[cmd] = json!([x.status.code(), sha, hex(&x.stderr)]);
            require!(
                facts[cmd] == c["reports"][cmd]["old"],
                "{cmd} changed for {h}"
            );
        }
        g.finish(&key, &format!("schema-{}", c["schema"]), facts)?;
    }
    // Require fresh output in each path, not a successful test that left the old file behind.
    let debug = Path::new("target/debug/quorum");
    let hash = file_hash(debug)?;
    require!(
        native::cli_capture(debug, "P.queue")? == native::capture("P.queue")?,
        "wrong debug binary"
    );
    save(
        &g.out.join("debug.json"),
        &json!({"binary":hash,"profile":"test"}),
    )?;
    for path in ["replacement-evidence", "duel-evidence"] {
        fs::rename(Path::new("target").join(path), g.work.join(path))?;
    }
    let x = Command::new("cargo")
        .args([
            "test",
            "--locked",
            "--offline",
            "--test",
            "replacement_raft",
            "--test",
            "replacement_paxos",
            "--test",
            "duel",
        ])
        .output()?;
    fs::write(g.out.join("repeat.stdout"), x.stdout)?;
    fs::write(g.out.join("repeat.stderr"), x.stderr)?;
    require!(
        x.status.success() && file_hash(debug)? == hash,
        "wrong test repeat"
    );
    let m = slots(g)?;
    for c in m["tapes"].as_array().unwrap() {
        slot(g, c, &m["implementation"]).map_err(|e| format!("{}: {e}", c["path"]))?;
    }
    compatibility(g, &m["implementation"])?;
    require!(file_hash(debug)? == hash, "oracle binary changed");
    Ok(())
}

// The target paths here are outputs from this run's isolated cargo test,
// never the inventory or a source of expectations.
fn slot(g: &mut Gate, c: &V, imp: &V) -> R<()> {
    let name = field(c, "path")?;
    let old = g.work.join("legacy").join(name);
    let key = format!("c24/{name}");
    let dir = g.artifact(&key)?;
    let bytes = if let Some(id) = name
        .strip_prefix("captures/")
        .and_then(|s| s.strip_suffix(".a.jsonl"))
    {
        let b = native::capture(id)?;
        require!(native::capture(id)? == b, "different repeat capture {id}");
        require!(native::cli_capture(&g.q, id)? == b, "not repeatable");
        b
    } else {
        let first = fs::read(g.work.join("replacement-evidence").join(name))?;
        require!(
            first == fs::read(Path::new("target/replacement-evidence").join(name))?,
            "test capture not repeatable"
        );
        first
    };
    fs::write(dir.join("tape.jsonl"), &bytes)?;
    same_body(&fs::read(&old)?, &bytes, imp, &g.identity)?;
    let t = Tape::read(&bytes)?;
    let h = field(c, "source_sha256")?;
    let check = |kind: &str, v: &V| -> R<()> {
        save(&dir.join(format!("{kind}.json")), v)?;
        compare_report(
            read(&old.with_extension(format!("{kind}.json")))?,
            v,
            h,
            &t.sha256,
            (kind == "replay").then_some((imp, &g.identity)),
        )
    };
    check(
        "inspect",
        &json!({"projection":t.projection.summary(),"source_sha256":t.sha256}),
    )?;
    check("prefixes", &native::prefixes(&t)?)?;
    if name.starts_with("raft-controls/") || name.starts_with("paxos-controls/") {
        let file = Path::new(name).with_extension("expect.json");
        let expect = read(&Path::new("target/replacement-evidence").join(&file))?;
        require!(
            expect == read(&g.work.join("replacement-evidence").join(file))?,
            "wrong control repeat"
        );
        check("expect", &expect)?;
        if name.starts_with("paxos-controls/") {
            require!(
                expect["judgments"] == c["judgments"],
                "wrong control judgments"
            );
        }
    }
    if old.with_extension("vote.json").is_file() {
        match quorum::vote::verify(&t) {
            Ok(v) => check("vote", &json!(v))?,
            Err(e) => {
                fs::write(dir.join("vote.error"), &e)?;
                require!(
                    fs::metadata(old.with_extension("vote.json"))?.len() == 0
                        && format!("{e}\n")
                            == fs::read_to_string(old.with_extension("vote.json.stderr.txt"))?,
                    "different vote refusal"
                );
            }
        }
    }
    if old.with_extension("account.json").is_file() {
        let v = quorum::paxos_account::examine(&bytes);
        check("account", &v)?;
        let text = quorum::paxos_account::human(&v);
        fs::write(dir.join("account.txt"), &text)?;
        let prior = fs::read_to_string(old.with_extension("account.txt"))?;
        let expected = prior.replacen(
            &format!("Source SHA-256: \"{h}\""),
            &format!("Source SHA-256: \"{}\"", t.sha256),
            1,
        );
        require!(text == expected, "human report changed");
    }
    let grade = field(&c["judgments"], "honest_replay")?;
    match (grade, replay::replay(&t, Mode::Strict, scenarios::factory)) {
        ("passes", Ok(r)) => check("replay", &json!(r))?,
        ("diverges", Err(e)) => {
            fs::write(dir.join("replay.error"), &e)?;
            require!(
                format!("{e}\n")
                    == fs::read_to_string(old.with_extension("replay.json.stderr.txt"))?,
                "changed replay rejection"
            );
        }
        _ => return Err("wrong honest replay outcome".into()),
    }
    g.finish(&key, h, json!({"tape":t.sha256,"honest_replay":grade}))
}

fn compatibility(g: &mut Gate, old: &V) -> R<()> {
    let oracle = g.bundle("oracle").to_path_buf();
    // Both scripts are checked by helpers.sha256. Their fixed debug binary
    // and fixed output directory live only in this disposable checkout.
    let log = output(
        Command::new("python3")
            .args(["-E", "-s", "-B", "scripts/replacement_legacy_reports.py"])
            .arg(&oracle),
    )?;
    fs::write(g.out.join("oracle.log"), log)?;
    let base = Path::new("target/replacement-evidence/legacy");
    let comparison = read(&base.join("comparison.json"))?;
    require!(
        comparison["complete_reports_equal"] == 450
            && comparison["accepted_judgments"]
                .as_object()
                .map(|m| m.len())
                == Some(4),
        "old judgments changed"
    );
    save(&g.out.join("legacy-comparison.json"), &comparison)?;
    let index = read(&oracle.join("snapshot-inventory.json"))?;
    for group in ["account_cases", "duel_cases"] {
        for (i, case) in index[group].as_array().unwrap().iter().enumerate() {
            let key = format!("oracle/{group}/{i:03}");
            let dir = g.artifact(&key)?;
            for (file, kind) in [
                ("report.json", "json_report"),
                ("human.txt", "human_report"),
            ] {
                let path = base.join(group).join(format!("{i:03}")).join(file);
                require!(
                    file_hash(&path)? == case["sha256"][kind],
                    "oracle report mismatch"
                );
                fs::copy(path, dir.join(file))?;
            }
            g.finish(&key, field(case, "input")?, case["sha256"].clone())?;
        }
    }
    let references = read(&g.work.join("legacy/compatibility.json"))?;
    require!(
        references.as_array().map(Vec::len) == Some(6),
        "legacy projections"
    );
    for reference in references.as_array().unwrap() {
        let name = field(reference, "scenario")?;
        let (relative, current) = if name == "declared-faulty-answer-control" {
            let file = "target/duel-evidence/declared-faulty-answer-to-first-choice.jsonl";
            same_body(
                &fs::read(g.work.join("legacy/declared-duel-control.jsonl"))?,
                &fs::read(file)?,
                old,
                &g.identity,
            )?;
            let a = fs::read(file)?;
            require!(
                a == fs::read(
                    g.work
                        .join("duel-evidence/declared-faulty-answer-to-first-choice.jsonl")
                )?,
                "faulty control not repeatable"
            );
            fs::write(g.out.join("declared-duel-control.jsonl"), a)?;
            (file, PathBuf::from(file))
        } else {
            (
                field(reference, "reference")?,
                g.out
                    .join(format!("c24/captures/{name}.a.jsonl/tape.jsonl")),
            )
        };
        let result: V = serde_json::from_str(&output(
            Command::new("python3")
                .args(["-E", "-s", "-B", "scripts/replacement_compatibility.py"])
                .arg(&oracle)
                .arg(relative)
                .arg(&current),
        )?)?;
        save(&g.out.join(format!("projection-{name}.json")), &result)?;
        let mut expected = reference.clone();
        for k in ["scenario", "reference"] {
            expected.as_object_mut().unwrap().remove(k);
        }
        expected["current_sha256"] = json!(file_hash(&current)?);
        require!(result == expected, "legacy causal projection: {name}");
    }
    Ok(())
}
fn reset(g: &Gate) -> R<(PathBuf, V)> {
    let root = g.work.join("reset");
    output(
        Command::new("git")
            .args(["clone", "--no-hardlinks", "--no-checkout", "--quiet"])
            .arg(&g.root)
            .arg(&root),
    )?;
    git(&root, &["checkout", "--quiet", "--detach", &g.revision])?;
    output(
        Command::new("git")
            .current_dir(&root)
            .arg("apply")
            .arg(g.bundle("reset").join("reset-only.diff")),
    )?;
    require!(
        git(&root, &["diff", "--name-only"])? == "src/raft.rs",
        "unexpected reset variant"
    );
    let b = Command::new("cargo")
        .current_dir(&root)
        .args(["build", "--offline", "--locked", "--bin", "quorum"])
        .output()?;
    fs::write(g.out.join("reset-build.log"), b.stderr)?;
    require!(b.status.success(), "reset build failed");
    let q = root.join("target/debug/quorum");
    let mut imp = g.identity.clone();
    imp["dirty"] = json!(true);
    imp["source_sha256"] = json!(seal::source(&root)?);
    save(
        &g.out.join("reset.json"),
        &json!({"implementation":imp,"binary":file_hash(&q)?}),
    )?;
    Ok((q, imp))
}

fn pair(q: &Path, name: &str, d: &Path) -> R<V> {
    let mut cmd = Command::new(q);
    cmd.arg("bridge-capture");
    if let Some((prefix, args)) = name.split_once("-sweep-") {
        let (id, n) = args.split_once('-').ok_or("bad branch")?;
        cmd.arg(format!("{prefix}-sweep")).arg(d).args([id, n]);
    } else {
        cmd.arg(name).arg(d);
    }
    Ok(serde_json::from_str(&output(&mut cmd)?)?)
}
fn bridge(g: &mut Gate, q: &Path, imp: &V, key: &str, source: &V, slot: &V) -> R<()> {
    let root = g.work.join("Bridge").join(key);
    let name = key.trim_end_matches("-mutant");
    let job = format!("bridge/{key}");
    let dest = g.out.join(&job);
    let again = g.work.join("repeat").join(key);
    let a = pair(q, name, &dest)?;
    let b = pair(q, name, &again)?;
    save(&dest.join("report.json"), &a)?;
    let mut old = read(&root.join("report.json"))?;
    let scenario = if let Some((prefix, args)) = name.split_once("-sweep-") {
        let (id, n) = args.split_once('-').ok_or("missing cut count")?;
        require!(
            a["cuts"][0][0]["input_id"] == id.parse::<u64>()?
                && a["cuts"][0][0]["completed_results"] == n.parse::<u64>()?,
            "shifted bridge cut"
        );
        format!("{prefix}-sweep")
    } else {
        name.into()
    };
    require!(
        a == b
            && a["scenario"] == scenario
            && slot["report"] == file_hash(&root.join("report.json"))?,
        "bridge report substitution"
    );
    for side in ["old", "timed"] {
        let file = format!("{side}.jsonl");
        let original = fs::read(root.join(&file))?;
        let fresh = fs::read(dest.join(&file))?;
        require!(
            slot[side] == hex(&original) && fresh == fs::read(again.join(file))?,
            "pair role or repeat differs"
        );
        same_body(&original, &fresh, source, imp)?;
        compare_report(
            old[side].take(),
            &a[side],
            &hex(&original),
            &hex(&fresh),
            Some((source, imp)),
        )?;
        old[side] = a[side].clone();
        save(
            &dest.join(format!("{side}-prefixes.json")),
            &native::prefixes(&Tape::read(&fresh)?)?,
        )?;
    }
    require!(old == a, "bridge mapping changed");
    g.finish(&job,"Bridge/index",json!({"old":a["old"]["source_sha256"],"timed":a["timed"]["source_sha256"],"variant":imp["dirty"]}))
}

fn judgment(g: &mut Gate, q: &Path, imp: &V, key: &str, source: &V, slot: &V) -> R<()> {
    let root = g.work.join("Jdg").join(key);
    let job = format!("judge/{key}");
    let dest = g.artifact(&job)?;
    let name = format!("judge-{}", key.trim_end_matches("-mutant"));
    let path = dest.join("tape.jsonl");
    let mut cmd = Command::new(q);
    cmd.arg(&name);
    let x = cmd.output()?;
    fs::write(&path, &x.stdout)?;
    let y = cmd.output()?;
    require!(
        x.status.success() && y.status.success() && x.stdout == y.stdout,
        "judge recapture"
    );
    same_body(&fs::read(root.join("tape.jsonl"))?, &x.stdout, source, imp)?;
    require!(
        file_hash(&root.join("tape.jsonl"))? == slot["tape"],
        "wrong judge input"
    );
    let fresh = hex(&x.stdout);
    save(
        &dest.join("prefixes.json"),
        &native::prefixes(&Tape::read(&x.stdout)?)?,
    )?;
    for (tool, kind) in [("progress", "report"), ("replay", "replay")] {
        let old = root.join(format!("{kind}.json"));
        require!(file_hash(&old)? == slot[kind], "wrong exhibit");
        let r: V = serde_json::from_str(&output(Command::new(q).arg(tool).arg(&path))?)?;
        save(&dest.join(format!("{kind}.json")), &r)?;
        compare_report(
            read(&old)?,
            &r,
            field(slot, "tape")?,
            &fresh,
            (kind == "replay").then_some((source, imp)),
        )?;
    }
    g.finish(
        &job,
        "Jdg/index",
        json!({"tape":fresh,"original":slot["tape"]}),
    )
}

pub fn paired(g: &mut Gate) -> R<()> {
    eprintln!("bridge, judgments and twins");
    let (variant, changed) = reset(g)?;
    let primary = g.q.clone();
    let base = g.identity.clone();
    fs::create_dir(g.out.join("bridge"))?;
    fs::create_dir(g.work.join("repeat"))?;
    for group in ["Bridge", "Jdg"] {
        let index = read(&g.bundle(group).join("index.json"))?;
        let mut mutants = 0;
        for (key, slot) in index["cases"].as_object().unwrap() {
            let (q, imp, prior) = if key.ends_with("-mutant") {
                mutants += 1;
                (
                    &variant,
                    &changed,
                    if group == "Bridge" {
                        "candidate-mutant"
                    } else {
                        "variant"
                    },
                )
            } else {
                (&primary, &base, "candidate")
            };
            let src = &index["implementations"][prior];
            if group == "Bridge" {
                bridge(g, q, imp, key, src, slot)
            } else {
                judgment(g, q, imp, key, src, slot)
            }
            .map_err(|e| format!("{group} {key}: {e}"))?;
        }
        require!(mutants == 3, "missing reset identities");
    }
    let index = read(&g.bundle("Jdg").join("twins.json"))?;
    for (name, v) in index["cases"].as_object().unwrap() {
        let key = format!("twin/{name}");
        let dir = g.work.join("twins").join(name);
        let bytes = fs::read(dir.join("tape.jsonl"))?;
        let t = Tape::read(&bytes)?;
        let rep = quorum::progress::examine(&t)?;
        save(&g.artifact(&key)?.join("report.json"), &rep)?;
        let producer = &index["builds"][field(v, "build")?];
        let replay = read(&dir.join("replay.json"))?;
        require!(
            t.sha256 == v["tape"]
                && json!(t.projection.header.unwrap().implementation) == *producer
                && replay["source_sha256"] == t.sha256
                && replay["replay_implementation"] == *producer
                && replay["uncertified_answers"] == 0
                && rep == read(&dir.join("report.json"))?
                && rep["source_sha256"] == t.sha256,
            "wrong twin {name}"
        );
        g.finish(
            &key,
            "Jdg/twins",
            json!({"reader_only":true,"tape":t.sha256}),
        )?;
    }
    Ok(())
}
