use super::*;

pub struct Claim {
    pub source: String,
    pub family: String,
    pub scope: String,
    pub line: String,
}
pub type Claims = BTreeMap<String, Claim>;

pub fn unique(names: impl IntoIterator<Item = String>) -> R<BTreeSet<String>> {
    let mut s = BTreeSet::new();
    for n in names {
        require!(s.insert(n.clone()), "duplicate {n}");
    }
    Ok(s)
}
pub fn rows(text: &str) -> R<BTreeMap<String, String>> {
    let mut lines = BTreeMap::new();
    require!(
        text.ends_with('\n') && !text.contains('\r'),
        "not literal LF rows"
    );
    for line in text.lines() {
        let v: V = serde_json::from_str(line)?;
        let id = field(&v, "id")?;
        require!(
            lines.insert(id.into(), line.into()).is_none(),
            "duplicate ID {id}"
        );
    }
    Ok(lines)
}
pub fn reconcile(actual: &BTreeMap<String, String>, expected: &BTreeMap<String, String>) -> R<()> {
    for (id, row) in expected {
        require!(actual.get(id) == Some(row), "wrong or missing literal {id}");
    }
    require!(actual.len() == expected.len(), "extra declaration");
    Ok(())
}

fn declarations(g: &Gate) -> R<Claims> {
    let frozen = rows(&fs::read_to_string(
        g.bundle("freeze").join("cases-b.jsonl"),
    )?)?;
    require!(
        frozen.len() == 1557 && frozen.keys().filter(|k| k.starts_with("R.")).count() == 1137,
        "revision B denominator"
    );
    let mut embedded = BTreeMap::new();
    for f in [
        "raft_time/raft",
        "paxos_time/first",
        "paxos_time/colocated",
        "paxos_time/split",
        "paxos_time/churn",
        "paxos_time/immediate",
    ] {
        for (k, v) in rows(&fs::read_to_string(format!("src/{f}-b.jsonl"))?)? {
            require!(
                embedded.insert(k, v).is_none(),
                "overlapping B declarations"
            );
        }
    }
    reconcile(&embedded, &frozen)?;
    let mut cases = frozen.clone();
    for (source, name) in [
        ("T", "return"),
        ("Y", "retry"),
        ("H", "heal"),
        ("E", "exhaustion"),
        ("C", "controls"),
    ] {
        let text = fs::read_to_string(format!("src/paxos_time/{name}.jsonl"))?;
        if source == "C" {
            // Original controls file in the colocated patch.
            require!(
                hex(text.as_bytes())
                    == "f6251f7b8bfc01dd0e1f4d0ab9bed394760110f4fb69f32b2c19f83d5b2fc82c",
                "changed availability controls"
            );
        } else {
            require!(
                text == fs::read_to_string(g.bundle(source).join("declared.jsonl"))?,
                "changed {name} supplement"
            );
        }
        for (k, v) in rows(&text)? {
            require!(
                cases.insert(k, v).is_none(),
                "supplement overlaps another case"
            );
        }
    }
    // These three are inline in the subject. Use the accepted readers' cases.
    for id in ["R.entries", "R.grants", "P.queue"] {
        let p = if id == "P.queue" {
            g.bundle("F").join("P.queue.progress.json")
        } else {
            g.work.join("R").join(id).join("report.json")
        };
        let v = read(&p)?;
        require!(
            cases.insert(id.into(), v["case"].to_string()).is_none(),
            "duplicate inline case"
        );
    }
    let mut claims = Claims::new();
    for l in include_str!("../claims.tsv").lines() {
        let cols = l.split('\t').collect::<Vec<_>>();
        let [scope, family, count, source, _] = cols[..] else {
            return Err("bad claim".into());
        };
        let n = count.parse::<usize>()?;
        for i in 0..n {
            let id = if scope == "matrix" || n > 1 {
                format!("{family}.{i:04}")
            } else {
                family.to_owned()
            };
            require!(
                frozen.contains_key(&id) == (scope == "matrix"),
                "scope mismatch {id}"
            );
            let line = cases.remove(&id).ok_or_else(|| format!("missing {id}"))?;
            let v: V = serde_json::from_str(&line)?;
            require!(
                v["id"] == id
                    && v["family"]
                        == if id == "P.heal.learner" {
                            "P.heal"
                        } else {
                            family
                        },
                "wrong family {id}"
            );
            claims.insert(
                id,
                Claim {
                    scope: scope.into(),
                    family: family.into(),
                    source: source.into(),
                    line,
                },
            );
        }
    }
    require!(
        cases.is_empty() && claims.len() == 1582,
        "R/P registry is not 1557 + 2 + 22 + 1"
    );
    Ok(claims)
}

pub fn plan(g: &mut Gate) -> R<Claims> {
    for (key, source, file) in [
        ("R", "R", "runs.tar.xz"),
        ("S", "S", "runs.tar.xz"),
        ("C", "C", "runs.tar.xz"),
        ("Ch", "Ch", "runs.tar.xz"),
        ("I", "I", "runs.tar.xz"),
        ("T", "T", "runs.tar.xz"),
        ("Jdg", "Jdg", "exhibits.zip"),
        ("twins", "Jdg", "twins.zip"),
        ("Bridge", "Bridge", "pairs.zip"),
        ("probes", "R", "probes.zip"),
        ("bad", "R", "fable.zip"),
        ("edits", "Jdg", "challenge.zip"),
        ("bridge-edits", "Bridge", "challenge.zip"),
        ("legacy", "L", "c24/evidence.tar.xz"),
        ("hostile-ch", "ch", "controls.tar.xz"),
        ("hostile-i", "i", "controls.tar.xz"),
        ("hostile-t", "t", "controls.tar.xz"),
        ("hostile-h", "h", "tapes.tar.xz"),
        ("hostile-hr", "hr", "tapes.tar.xz"),
    ] {
        let src = g.bundle(source).join(file);
        seal::extract(&src, &g.work.join(key)).map_err(|e| format!("{key}: {e}"))?;
    }
    let claims = declarations(g)?;
    let mut registry = vec![];
    for (id, c) in &claims {
        registry.push(id.clone());
        g.expect(format!("history/{id}"), c.source.clone())?;
    }
    for s in ["wake-cuts", "wake-custody"] {
        registry.push(s.into());
        g.expect(format!("history/{s}"), "W".into())?;
    }
    let old = read(&g.bundle("L").join("c24/manifest.json"))?;
    let scenarios = old["scenarios"].as_array().ok_or("no c24 scenarios")?;
    require!(scenarios.len() == 48, "old scenario count");
    registry.extend(scenarios.iter().map(|v| v.as_str().unwrap().to_string()));
    for (source, index, group, n) in [
        ("Jdg", "index", "judge", 34),
        ("Jdg", "twins", "twin", 14),
        ("Bridge", "index", "bridge", 129),
    ] {
        let v = read(&g.bundle(source).join(format!("{index}.json")))?;
        let cases = v["cases"].as_object().ok_or("no case index")?;
        require!(cases.len() == n, "{group} count");
        for name in cases.keys() {
            if group == "judge" && !name.ends_with("-mutant") {
                registry.push(format!("judge-{name}"));
            }
            g.expect(format!("{group}/{name}"), format!("{source}/{index}"))?;
        }
    }
    let expected = unique(registry)?;
    let actual = unique(scenarios::names().map(str::to_string))?;
    let cli = unique(
        output(Command::new(&g.q).arg("scenarios"))?
            .lines()
            .map(str::to_string),
    )?;
    require!(
        expected.len() == 1663 && actual == expected && cli == expected,
        "registry difference {:?}",
        actual.symmetric_difference(&expected).collect::<Vec<_>>()
    );
    save(&g.out.join("registry.json"), &json!(expected))?;
    let accepted = test_names(&fs::read_to_string(g.bundle("tests").join("clean.log"))?)?;
    require!(
        accepted.len() == 438,
        "unrecognized accepted test inventory"
    );
    for name in accepted {
        g.expect(format!("test/{name}"), "literal-or-regression".into())?;
    }
    history::plan(g)?;
    controls::plan(g)?;
    probe_obligations(g)?;
    Ok(claims)
}

pub(super) fn probe_obligations(g: &mut Gate) -> R<()> {
    if g.invocation == Run::BothProbes {
        for name in ["bench", "audit"] {
            g.expect(format!("probe/{name}"), "independent".into())?;
        }
    }
    Ok(())
}

pub(super) fn test_names(log: &str) -> R<BTreeSet<String>> {
    for line in log
        .lines()
        .filter(|s| s.starts_with("test ") && !s.starts_with("test result:"))
    {
        require!(line.ends_with(" ... ok"), "not a passing test: {line}");
    }
    unique(log.lines().filter_map(|s| {
        s.strip_prefix("test ")?
            .strip_suffix(" ... ok")
            .map(str::to_owned)
    }))
}
pub fn tests(g: &mut Gate) -> R<()> {
    for (label, args) in [
        ("fmt", vec!["fmt", "--all", "--check"]),
        (
            "clippy",
            vec![
                "clippy",
                "--offline",
                "--locked",
                "--all-targets",
                "--",
                "-D",
                "warnings",
            ],
        ),
        ("rust", vec!["test", "--locked", "--offline"]),
    ] {
        let x = Command::new("cargo").args(args).output()?;
        fs::write(g.out.join(format!("{label}.stderr")), &x.stderr)?;
        fs::write(g.out.join(format!("{label}.stdout")), &x.stdout)?;
        require!(x.status.success(), "failed {label}");
        if label == "rust" {
            for name in test_names(std::str::from_utf8(&x.stdout)?)? {
                g.finish(
                    &format!("test/{name}"),
                    "literal-or-regression",
                    json!("passed"),
                )?;
            }
            require!(
                !g.todo.keys().any(|k| k.starts_with("test/")),
                "missing required Rust tests"
            );
        }
    }
    Ok(())
}
