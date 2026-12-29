//! Working-tree replacement baseline, not a custody run or an acceptance.
//! The only inventory is the ordered tape array from the accepted c24 manifest.
use super::*;
use quorum::paxos_account;
use sha2::{Digest, Sha256};

pub(super) const C24: &str = "be78fa16a343329b7dd3adaf22f0e843980b652c946c35f6ac29565436bb730b";
const COMMISSION: &str = "89df22ed837dc34b3f7fc3bba55d4b2afaaafaa29f16b673f04c17031d9a899c";
const EXTRACT: &str = "9704dedd154826486c440ca17a2aec1b537f206cfe09e200b041776b9b72100b";
pub(super) const FAULT: &str = "target/duel-evidence/declared-faulty-answer-to-first-choice.jsonl";
const OUTPUT: &str = "target/replacement-evidence";

fn prior() -> V {
    json!({"crate_name":"quorum","version":"0.1.0","dirty":false,
        "revision":"c24efe4fdfe94a0bab525aad454bf9c8aa879619",
        "source_sha256":"d6c852799ee5aed5e6a41ac10e2f8e2abd5c143243e907d32503a5cf4705b752"})
}

// Reproduce the pinned digest, not an old tape. Require the actual header
// bytes first; only the producer tuple changes in the header fed to SHA-256.
// The rest is the untouched current byte slice, never decoded and rewritten.
fn role_digest(tape: &Tape, bytes: &[u8], implementation: &V) -> R<String> {
    let mut header = tape.rows.first().ok_or("missing header")?.clone();
    require!(
        header.fields["implementation"] == *implementation,
        "wrong tape implementation"
    );
    let current = tape::encode(std::slice::from_ref(&header));
    let body = bytes
        .strip_prefix(&current[..])
        .ok_or("noncanonical current header")?;
    header.fields.insert("implementation".into(), prior());
    let digest = Sha256::new()
        .chain_update(tape::encode(&[header]))
        .chain_update(body);
    Ok(format!("{:x}", digest.finalize()))
}

fn inventory() -> R<(Vec<V>, Vec<String>)> {
    let text = include_str!("../c24.jsonl");
    require!(hex(text.as_bytes()) == EXTRACT, "unreviewed c24 extract");
    let mut names = vec![];
    let mut roles = vec![];
    let mut paths = BTreeSet::new();
    for line in text.lines() {
        let role: V = serde_json::from_str(line)?;
        let path = field(&role, "path")?;
        seal::relative(path)?;
        require!(paths.insert(path.to_owned()), "duplicate c24 role");
        if let Some(capture) = path.strip_prefix("captures/") {
            names.push(
                capture
                    .strip_suffix(".a.jsonl")
                    .ok_or("bad capture")?
                    .to_owned(),
            );
        }
        roles.push(role);
    }
    require!(
        roles.len() == 124 && names.len() == 48,
        "wrong c24 inventory"
    );
    Ok((roles, names))
}

// Only custody has the original archive. Prove the baseline extract represents
// the very same roles, order, old headers' digests and frozen judgments.
pub(super) fn check_inventory(manifest: &V) -> R<()> {
    let (roles, names) = inventory()?;
    require!(
        manifest["implementation"] == prior()
            && manifest["tapes"] == json!(roles)
            && manifest["scenarios"] == json!(names),
        "c24 extract differs from accepted manifest"
    );
    Ok(())
}

// Directory enumeration is only a closure check, never case selection.
fn close_test_roles(out: &Path, roles: &[V]) -> R<()> {
    let mut expected = BTreeSet::new();
    for role in roles {
        let path = field(role, "path")?;
        if !path.starts_with("captures/") {
            expected.insert(path.to_owned());
        }
    }
    let mut actual = BTreeSet::new();
    for group in [
        "raft-sweep",
        "paxos-sweep",
        "raft-controls",
        "paxos-controls",
    ] {
        for file in seal::files(&out.join(group))? {
            if file.ends_with(".jsonl") {
                actual.insert(format!("{group}/{file}"));
            }
        }
    }
    require!(actual == expected, "wrong test role set");
    Ok(())
}

fn source_manifest(root: &Path) -> R<String> {
    let mut manifest = String::new();
    let paths = git(
        root,
        &[
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "--",
            "Cargo.lock",
            "Cargo.toml",
            "build.rs",
            "src",
            "tests",
            "scripts",
            "docs",
            "tools/recorded-time-custody",
        ],
    )?;
    for path in paths.lines().collect::<BTreeSet<_>>() {
        seal::relative(path)?;
        let p = root.join(path);
        // The baseline describes the working tree, not the index (which
        // can still list an unstaged deletion).
        if !p.try_exists()? && !p.is_symlink() {
            continue;
        }
        require!(
            fs::canonicalize(&p)? == p && p.is_file(),
            "source alias: {path}"
        );
        manifest.push_str(&format!("{}  {path}\n", file_hash(&p)?));
    }
    Ok(manifest)
}

fn identity(root: &Path) -> R<V> {
    let imp = tape::Implementation::current();
    let dirty = git(
        root,
        &[
            "status",
            "--porcelain",
            "--untracked-files=all",
            "--",
            "src",
            "Cargo.toml",
            "Cargo.lock",
            "build.rs",
        ],
    )?;
    require!(
        imp.revision == git(root, &["rev-parse", "HEAD"])?
            && imp.dirty != dirty.is_empty()
            && imp.source_sha256 == seal::source(root)?
            && imp.source_sha256 == SOURCE,
        "wrong product or stale runner"
    );
    Ok(json!(imp))
}

fn prepare(root: &Path, oracle: &Path) -> R<()> {
    let out = root.join(OUTPUT);
    let target = root.join("target");
    require!(
        !oracle.starts_with(&target) && !target.starts_with(oracle),
        "input/output overlap"
    );
    for dir in [&target, &out, &root.join("target/duel-evidence")] {
        if dir.try_exists()? || dir.is_symlink() {
            require!(
                dir.is_dir() && !dir.is_symlink(),
                "aliased output {}",
                dir.display()
            );
        }
    }
    let fault = root.join(FAULT);
    require!(
        !fault.is_symlink() && (!fault.try_exists()? || fault.is_file()),
        "aliased Duel control"
    );
    seal::closed(oracle, legacy_reports::PIN)?;
    inventory()?;
    identity(root)?;
    let manifest = source_manifest(root)?;
    // A cached file cannot substitute for a test that no longer produces its witness.
    fresh_accounts::prepare(&read(&oracle.join("snapshot-inventory.json"))?)?;
    if out.try_exists()? {
        fs::remove_dir_all(&out)?;
    }
    if fault.try_exists()? {
        fs::remove_file(fault)?;
    }
    fs::create_dir_all(&out)?;
    fs::write(out.join("source-manifest.sha256"), manifest)?;
    Ok(())
}

struct Commands {
    binary: PathBuf,
    out: PathBuf,
    records: Vec<V>,
}

fn pretty(value: &V) -> R<String> {
    Ok(format!("{}\n", serde_json::to_string_pretty(value)?))
}

impl Commands {
    // Compare complete CLI streams with the linked reader, retaining both
    // streams even for expected refusals. Only an ordinary exit 1 is a refusal.
    fn check(&mut self, args: &[&str], dest: &Path, expected: Result<String, String>) -> R<()> {
        let result = Command::new(&self.binary).args(args).output()?;
        let stdout = dest
            .strip_prefix(&self.out)?
            .to_str()
            .ok_or("destination")?;
        let stderr = format!("{stdout}.stderr.txt");
        fs::write(dest, &result.stdout)?;
        fs::write(self.out.join(&stderr), &result.stderr)?;
        let mut argv = vec![self.binary.to_str().ok_or("binary path")?];
        argv.extend_from_slice(args);
        self.records.push(
            json!({"argv":argv,"returncode":result.status.code(),"stdout":stdout,"stderr":stderr}),
        );
        println!("{}: {} {stdout}", args[0], result.status);
        let (code, out, err) = match expected {
            Ok(text) => (0, text, String::new()),
            Err(e) => (1, String::new(), format!("{e}\n")),
        };
        require!(
            result.status.code() == Some(code)
                && result.stdout == out.as_bytes()
                && result.stderr == err.as_bytes(),
            "CLI differs from linked reader: {argv:?}"
        );
        Ok(())
    }

    fn capture(&mut self, name: &str) -> R<()> {
        let bytes = native::capture(name)?;
        let summary = Tape::read(&bytes)?.projection.summary();
        for letter in ["a", "b"] {
            let path = self.out.join(format!("captures/{name}.{letter}.jsonl"));
            self.check(
                &["capture", name, path.to_str().ok_or("capture path")?],
                &path.with_extension("capture.json"),
                Ok(format!("{summary}\n")),
            )?;
            require!(fs::read(path)? == bytes, "capture changed: {name}.{letter}");
        }
        Ok(())
    }

    fn tape(&mut self, role: &V, implementation: &V) -> R<V> {
        let relative = field(role, "path")?;
        let path = self.out.join(relative);
        let file = path.to_str().ok_or("tape path")?;
        let bytes = fs::read(&path)?;
        let t = Tape::read(&bytes)?;
        let header = t.projection.header.as_ref().ok_or("no header")?;
        require!(
            role["rows"] == t.rows.len() && role["prefixes"] == t.rows.len() + 1,
            "wrong role length"
        );
        require!(
            role_digest(&t, &bytes, implementation)? == role["source_sha256"],
            "wrong c24 tape"
        );
        let mut judgments = role["judgments"].clone();
        let mut expect = V::Null;
        if !relative.starts_with("captures/") {
            expect = read(&path.with_extension("expect.json"))?;
            // Raft cut records also carry the tape hash inside judgments.
            if judgments.get("source_sha256").is_some() {
                require!(
                    judgments["source_sha256"] == role["source_sha256"],
                    "bad old cut hash"
                );
                judgments["source_sha256"] = json!(t.sha256);
            }
            require!(
                expect["source_sha256"] == t.sha256 && expect["judgments"] == judgments,
                "fresh expectation differs from c24"
            );
        }
        let inspect = json!({"source_sha256": t.sha256,"projection":t.projection.summary()});
        self.check(
            &["inspect", file],
            &path.with_extension("inspect.json"),
            Ok(pretty(&inspect)?),
        )?;
        self.check(
            &["prefixes", file],
            &path.with_extension("prefixes.json"),
            Ok(pretty(&native::prefixes(&t)?)?),
        )?;
        let replay = match replay::replay(&t, Mode::Strict, scenarios::factory) {
            Ok(r) if judgments["honest_replay"] == "passes" => Ok(pretty(&json!(r))?),
            Err(e) if judgments["honest_replay"] == "diverges" => {
                let error = expect
                    .get("expected_error")
                    .unwrap_or(&judgments["replay_error"]);
                require!(*error == e, "wrong replay refusal");
                Err(e)
            }
            _ => return Err("wrong replay outcome".into()),
        };
        self.check(
            &["replay", file],
            &path.with_extension("replay.json"),
            replay,
        )?;
        let all = |algo: &str| header.nodes.iter().all(|node| node.algorithm == algo);
        if all("raft") {
            let vote = match quorum::vote::verify(&t) {
                Ok(r) if judgments["vote"] != "violates" => Ok(pretty(&json!(r))?),
                Err(e) if judgments["vote"] == "violates" && judgments["vote_error"] == e => Err(e),
                _ => return Err("wrong vote outcome".into()),
            };
            self.check(&["vote", file], &path.with_extension("vote.json"), vote)?;
        } else if all("multi-paxos") {
            let report = paxos_account::examine(&bytes);
            let violated = report["obligations"]
                .as_array()
                .ok_or("no obligations")?
                .iter()
                .any(|v| v["verdict"] == "violated");
            require!(
                report["world"]["error"].is_null()
                    && report["account_version"] == "multi-paxos-account/2"
                    && violated == (judgments["account"] == "violates"),
                "wrong account outcome"
            );
            self.check(
                &["paxos-account", file, "--json"],
                &path.with_extension("account.json"),
                Ok(pretty(&report)?),
            )?;
            self.check(
                &["paxos-account", file],
                &path.with_extension("account.txt"),
                Ok(paxos_account::human(&report)),
            )?;
        }
        Ok(
            json!({"path":relative,"source_sha256":t.sha256,"rows":t.rows.len(),"prefixes":t.rows.len()+1,"judgments":judgments}),
        )
    }
}

fn projections(oracle: &Path, out: &Path, implementation: &V) -> R<Vec<V>> {
    let mut comparisons = vec![];
    for (scenario, reference) in [
        ("raft", "target/slice2-evidence/raft.a.jsonl"),
        ("ping-pong", "target/slice2-evidence/ping-pong.a.jsonl"),
        ("calm", "target/calm-evidence/calm.a.jsonl"),
        (
            "duel-inclusion",
            "target/duel-evidence/duel-inclusion.a.jsonl",
        ),
        (
            "duel-exclusion",
            "target/duel-evidence/duel-exclusion.a.jsonl",
        ),
        ("declared-faulty-answer-control", FAULT),
    ] {
        let current = if reference == FAULT {
            let bytes = fs::read(FAULT)?;
            fs::write(out.join("declared-duel-control.jsonl"), &bytes)?;
            bytes
        } else {
            fs::read(out.join(format!("captures/{scenario}.a.jsonl")))?
        };
        let mut result =
            compatibility::compare(&fs::read(oracle.join(reference))?, &current, implementation)?;
        result["scenario"] = json!(scenario);
        if reference != FAULT {
            result["reference"] = json!(reference);
        }
        comparisons.push(result);
    }
    Ok(comparisons)
}

fn run(root: &Path, oracle: &Path) -> R<()> {
    let out = root.join(OUTPUT);
    let write = |file: &str, v: &V| -> R<()> {
        fs::write(out.join(file), legacy_reports::receipt(v)?)?;
        Ok(())
    };
    let source = fs::read_to_string(out.join("source-manifest.sha256"))?;
    require!(
        source == source_manifest(root)?,
        "source changed during validation"
    );
    let implementation = identity(root)?;
    let binary = root.join("target/debug/quorum");
    let hash = file_hash(&binary)?;
    require!(
        native::cli_capture(&binary, "P.queue")? == native::capture("P.queue")?,
        "wrong debug binary"
    );
    println!("Implementation: {implementation}; debug SHA-256: {hash}");
    let (roles, names) = inventory()?;
    close_test_roles(&out, &roles)?;
    let legacy = legacy_reports::regenerate(oracle, &out.join("legacy"), &binary, &hash)?;
    println!("{}", legacy_reports::summary(&legacy)?);
    let index = read(&oracle.join("snapshot-inventory.json"))?;
    fresh_accounts::check(&index, &binary)?;
    println!(
        "Fresh account regressions: 161 counterexamples and Duel control, citations and both CLI forms."
    );
    let commission = fs::read(oracle.join("provenance/replacement-commission.md"))?;
    require!(
        hex(&commission) == COMMISSION && index["replacement_commission_sha256"] == COMMISSION,
        "wrong replacement commission"
    );
    fs::write(out.join("replacement-commission.md"), commission)?;

    fs::write(
        out.join("scenario-names.txt"),
        format!("{}\n", names.join("\n")),
    )?;
    fs::create_dir(out.join("captures"))?;
    let mut commands = Commands {
        binary,
        out: out.clone(),
        records: vec![],
    };
    for name in &names {
        commands.capture(name)?;
    }
    let mut tapes = vec![];
    for role in roles {
        tapes.push(
            commands
                .tape(&role, &implementation)
                .map_err(|e| format!("{}: {e}", role["path"]))?,
        );
    }
    write("commands.json", &json!(commands.records))?;
    let comparisons = projections(oracle, &out, &implementation)?;
    write("compatibility.json", &json!(comparisons))?;
    let external = json!({"status":"incomplete","reason":"historical external experiment retired; baseline only","required_protocols":["raft","multi-paxos"],"probes":[]});
    write("external-probes.json", &external)?;
    seal::closed(oracle, legacy_reports::PIN)?;
    require!(
        source == source_manifest(root)?
            && file_hash(&commands.binary)? == hash
            && identity(root)? == implementation,
        "changed baseline subject"
    );
    write(
        "manifest.json",
        &json!({
            "baseline":"complete","acceptance":"incomplete","implementation":implementation,
            "commission_sha256":COMMISSION,"oracle_manifest_sha256":legacy_reports::PIN,
            "source_manifest_sha256":hex(source.as_bytes()),"scenarios":names,
            "c24_extract_sha256":EXTRACT,"binary_sha256":hash,
            "legacy_complete_reports_equal":legacy["complete_reports_equal"],
            "native_compatibility_comparisons":comparisons,"tapes":tapes,"external_probes":external,
        }),
    )?;
    println!(
        "Baseline only: 48 repeat captures, 124 roles, six projections. No external acceptance."
    );
    Ok(())
}

pub(super) fn command(args: &[String]) -> R<()> {
    let root = env::current_dir()?;
    match args {
        [phase, oracle] if phase == "prepare" => prepare(&root, &fs::canonicalize(oracle)?),
        [phase, oracle] if phase == "run" => run(&root, &fs::canonicalize(oracle)?),
        [phase] if phase == "seal" => {
            let out = root.join(OUTPUT);
            require!(
                read(&out.join("manifest.json"))?["baseline"] == "complete"
                    && out.join("validation.txt").is_file(),
                "unfinished baseline"
            );
            seal::seal(&out)?;
            println!(
                "Evidence: {}; SHA256SUMS {}",
                out.display(),
                file_hash(&out.join("SHA256SUMS"))?
            );
            Ok(())
        }
        _ => Err("use scripts/check-replacement-without-borrowed-memory.sh".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn role_binds_raw_body_and_checked_header() -> R<()> {
        let mut bytes = native::capture("raft")?;
        let tape = Tape::read(&bytes)?;
        let imp = json!(tape::Implementation::current());
        let old = inventory()?.0[0]["source_sha256"].clone();
        assert_eq!(role_digest(&tape, &bytes, &imp)?, old);
        assert!(role_digest(&tape, &bytes, &prior()).is_err());
        let row = bytes.iter().position(|&b| b == b'\n').unwrap() + 1;
        bytes.insert(row, b' ');
        let equivalent = Tape::read(&bytes)?;
        assert_eq!(equivalent.rows.len(), tape.rows.len());
        assert_ne!(role_digest(&equivalent, &bytes, &imp)?, old);
        Ok(())
    }

    #[test]
    fn frozen_roles_not_registry_or_test_discovery() -> R<()> {
        let (roles, names) = inventory()?;
        for (dir, n) in [
            ("captures/", 48),
            ("raft-sweep/", 39),
            ("paxos-sweep/", 29),
            ("raft-controls/", 3),
            ("paxos-controls/", 5),
        ] {
            assert_eq!(
                roles
                    .iter()
                    .filter(|r| r["path"].as_str().unwrap().starts_with(dir))
                    .count(),
                n
            );
        }
        assert_eq!(
            roles
                .iter()
                .filter(|r| r["judgments"]["honest_replay"] == "diverges")
                .count(),
            5
        );
        let mut original = json!({"implementation":prior(),"tapes":roles,"scenarios":names});
        check_inventory(&original)?;
        original["tapes"][0]["judgments"]["honest_replay"] = json!("diverges");
        assert!(check_inventory(&original).is_err());
        original["tapes"] = json!(roles);
        original["scenarios"].as_array_mut().unwrap().swap(0, 1);
        assert!(check_inventory(&original).is_err());
        Ok(())
    }
}
