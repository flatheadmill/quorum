//! Two independent seals. The first invocation and the reproduction use the
//! same absolute (but freshly created) layout: paths can enter Rust binaries.
use super::*;
use std::os::unix::fs::DirBuilderExt;

const BIN: &str = "recorded-time-probe";
const ARGV: [&str; 2] = ["../target/release/recorded-time-probe", "../raw"];
const PROFILE: &str = include_str!("../isolate.sb");
const COMPILE: &str = include_str!("../compile.sb");

pub fn template(name: &str) -> String {
    let text = match name {
        "Cargo.toml" => include_str!("../Cargo.toml"),
        "Cargo.lock" => include_str!("../Cargo.lock"),
        _ => unreachable!(),
    };
    text.replace("recorded-time-custody", BIN)
        .replace("path = \"../..\"", "path = \"../quorum\"")
}
fn regular(dir: &Path, name: &str) -> R<PathBuf> {
    let p = dir.join(name);
    require!(
        p == fs::canonicalize(&p)? && p.is_dir(),
        "linked directory {}",
        p.display()
    );
    Ok(p)
}
fn nonempty(p: &Path) -> R<()> {
    require!(
        !fs::read_to_string(p)?.trim().is_empty(),
        "empty {}",
        p.display()
    );
    Ok(())
}
pub(super) fn plan(g: &Gate, seat: &str, p: &Path, pin: &str) -> R<BTreeSet<String>> {
    let files = seal::closed(p, pin)?;
    require!(matches!(seat, "bench" | "audit"), "unknown seat");
    let fixed = [
        "plan.json",
        "prediction.md",
        "falsifier.md",
        "Cargo.toml",
        "Cargo.lock",
        "src/main.rs",
        "SHA256SUMS",
    ];
    for name in fixed {
        require!(files.contains(name), "missing {name}");
        nonempty(&p.join(name))?;
    }
    for f in files {
        require!(
            fixed.contains(&f.as_str())
                || (f.starts_with("src/")
                    && f.ends_with(".rs")
                    && f != "src/lib.rs"
                    && !f.starts_with("src/bin/"))
                || f.starts_with("input/"),
            "unexpected plan file {f}"
        );
    }
    for name in ["Cargo.toml", "Cargo.lock"] {
        require!(
            fs::read_to_string(p.join(name))? == template(name),
            "unexpected probe {name}"
        );
    }
    let v = read(&p.join("plan.json"))?;
    require!(
        !field(&v, "factory")?.trim().is_empty(),
        "missing probe factory"
    );
    let names = inventory::unique(
        v["outputs"]
            .as_array()
            .ok_or("outputs")?
            .iter()
            .map(|x| x.as_str().unwrap_or_default().to_owned()),
    )?;
    for n in &names {
        seal::relative(n)?;
    }
    for n in ["tape.jsonl", "report.json", "explanation.md"] {
        require!(names.contains(n), "missing {n}");
    }
    require!(
        v == json!({"seat":seat,"revision":g.revision,"tree":g.tree,"implementation":g.identity,
        "cargo_lock_sha256":LOCK,"toolchain":TOOLCHAIN,"profile":"release","dependency":"../quorum",
        "argv":ARGV,"env":{},"factory":v["factory"],"outputs":names}),
        "wrong probe contract {seat}"
    );
    Ok(names)
}
pub(super) fn observation(bytes: &[u8], identity: &V) -> R<V> {
    let t = Tape::read(bytes)?;
    let h = t.projection.header.as_ref().ok_or("missing probe header")?;
    require!(
        json!(h.implementation) == *identity,
        "foreign probe implementation"
    );
    let prefixes = native::prefixes(&t)?;
    let registered = scenarios::names().any(|s| s == h.scenario);
    let replay = if registered {
        native::strict(&t)?
    } else {
        json!("probe-factory: replay not reproduced by gate")
    };
    Ok(
        json!({"scenario":h.scenario,"rows":t.rows.len(),"tail":t.projection.tail(),"prefixes":prefixes,"registered":registered,"replay":replay}),
    )
}

fn artifacts(raw: &Path, names: &BTreeSet<String>, identity: &V) -> R<V> {
    require!(
        seal::files(raw)? == *names,
        "unexpected or missing probe output"
    );
    let mut hashes = BTreeMap::new();
    let mut observations = BTreeMap::new();
    for n in names {
        let p = raw.join(n);
        if n.ends_with(".jsonl") {
            let bytes = fs::read(&p)?;
            observations.insert(n, observation(&bytes, identity)?);
        }
        hashes.insert(n.clone(), file_hash(&p)?);
    }
    nonempty(&raw.join("explanation.md"))?;
    let r = read(&raw.join("report.json"))?;
    require!(
        r["implementation"] == *identity && r["tape_sha256"] == hashes["tape.jsonl"],
        "probe report misbound"
    );
    Ok(json!({"sha256":hashes,"observations":observations}))
}
pub(super) fn dependency(meta: &V, p: &Path, q: &Path) -> R<()> {
    let pkgs = meta["packages"].as_array().ok_or("missing package list")?;
    for (name, path) in [(BIN, p), ("quorum", q)] {
        let mut matches = pkgs.iter().filter(|v| v["name"] == name);
        let first = matches.next().ok_or("missing path dependency")?;
        let manifest = Path::new(field(first, "manifest_path")?);
        require!(
            matches.next().is_none()
                && first["source"].is_null()
                && fs::canonicalize(manifest)? == path.join("Cargo.toml"),
            "unexpected manifest for {name}"
        );
    }
    require!(
        pkgs.iter().filter(|v| v["source"].is_null()).count() == 2,
        "unexpected path source"
    );
    Ok(())
}

fn sandbox(profile: &str, root: &Path) -> R<Command> {
    let mut cmd = Command::new("/usr/bin/sandbox-exec");
    cmd.current_dir(root.join("plan")).env_clear();
    for (k, path) in [
        ("SEAT", root.to_owned()),
        ("RAW", root.join("raw")),
        ("INPUT", root.join("plan/input")),
        ("EXE", root.join("target/release").join(BIN)),
        ("CARGO", Path::new(&env::var("HOME")?).join(".cargo")),
        ("RUST", Path::new(&env::var("HOME")?).join(".rustup")),
        ("TOOLS", root.join("quorum/tools")),
    ] {
        cmd.arg("-D").arg(format!("{k}={}", path.display()));
    }
    cmd.args(["-p", profile]);
    Ok(cmd)
}

fn execute(g: &Gate, seat: &str, src: &Path, pin: &str, dest: &Path) -> R<String> {
    let names = plan(g, seat, src, pin)?;
    let root = PathBuf::from(format!("/private/tmp/quorum-{seat}-{pin}"));
    fs::DirBuilder::new().mode(0o700).create(&root)?;
    let p = root.join("plan");
    let q = root.join("quorum");
    let raw = dest.join("raw");
    fs::create_dir(dest)?;
    fs::create_dir(&p)?;
    fs::create_dir(root.join("tmp"))?;
    fs::create_dir(root.join("raw"))?;
    for f in seal::files(src)? {
        let path = p.join(&f);
        fs::create_dir_all(path.parent().unwrap())?;
        fs::write(path, fs::read(src.join(f))?)?;
    }
    seal::closed(&p, pin)?;
    output(
        Command::new("git")
            .args(["clone", "--no-hardlinks", "--no-checkout", "--quiet"])
            .arg(&g.root)
            .arg(&q),
    )?;
    git(&q, &["checkout", "--quiet", "--detach", &g.revision])?;
    let subject = || -> R<()> {
        require!(
            git(&q, &["rev-parse", "HEAD"])? == g.revision
                && git(&q, &["rev-parse", "HEAD^{tree}"])? == g.tree
                && git(&q, &["rev-parse", "--abbrev-ref", "HEAD"])? == "HEAD"
                && git(&q, &["status", "--porcelain"])?.is_empty()
                && file_hash(&q.join("Cargo.lock"))? == LOCK
                && seal::source(&q)? == g.identity["source_sha256"],
            "wrong probe checkout"
        );
        Ok(())
    };
    subject()?;
    require!(
        fs::canonicalize(p.join("../quorum"))? == q,
        "wrong dependency path"
    );
    let vars = BTreeMap::from([
        ("HOME", env::var("HOME")?),
        ("PATH", env::var("PATH")?),
        ("RUSTUP_TOOLCHAIN", TOOLCHAIN.to_owned()),
        ("LC_ALL", "C".to_string()),
        (
            "CARGO_TARGET_DIR",
            root.join("target").display().to_string(),
        ),
        ("TMPDIR", root.join("tmp").display().to_string()),
        ("XDG_CONFIG_HOME", root.join("tmp").display().to_string()),
        ("GIT_CONFIG_GLOBAL", "/dev/null".into()),
        ("GIT_CONFIG_NOSYSTEM", "1".into()),
    ]);
    let cargo = || -> R<Command> {
        let mut c = sandbox(COMPILE, &root)?;
        c.envs(&vars).arg("cargo");
        Ok(c)
    };
    let meta = output(cargo()?.args([
        "metadata",
        "--format-version",
        "1",
        "--locked",
        "--offline",
        "--filter-platform",
        "aarch64-apple-darwin",
    ]))?;
    dependency(&serde_json::from_str(&meta)?, &p, &q)?;
    let args = ["build", "--locked", "--offline", "--release", "--bin", BIN];
    let invocation = std::iter::once("cargo").chain(args).collect::<Vec<_>>();
    let build = cargo()?.args(args).output()?;
    fs::write(g.out.join(format!("{seat}.build.log")), &build.stderr)?;
    require!(build.status.success(), "probe build failed");
    let exe = root.join("target/release").join(BIN);
    let binary = file_hash(&exe)?;
    let run = sandbox(PROFILE, &root)?.args(ARGV).output()?;
    fs::write(dest.join("stdout"), &run.stdout)?;
    fs::write(dest.join("stderr"), &run.stderr)?;
    require!(run.status.success(), "probe failed: {}", run.status);
    fs::create_dir(&raw)?;
    for f in seal::files(&root.join("raw"))? {
        let path = raw.join(&f);
        fs::create_dir_all(path.parent().unwrap())?;
        fs::write(path, fs::read(root.join("raw").join(f))?)?;
    }
    let hashes = artifacts(&raw, &names, &g.identity)?;
    let receipt = json!({"seat":seat,"plan":pin,"revision":g.revision,"tree":g.tree,"implementation":g.identity,
        "driver":env::var("CUSTODY_DRIVER_SHA256")?,"lock":LOCK,"probe_lock":file_hash(&p.join("Cargo.lock"))?,"binary":binary,
        "toolchain":output(Command::new("rustc").arg("-vV"))?,"cargo":output(Command::new("cargo").arg("-V"))?,
        "cwd":p,"dependency":q,"build":invocation,"build_env":vars,"argv":ARGV,"env":{},"status":run.status.code(),
        "stdout":hex(&run.stdout),"stderr":hex(&run.stderr),"artifacts":hashes,
        "compile_profile":hex(COMPILE.as_bytes()),"run_profile":hex(PROFILE.as_bytes())});
    save(&dest.join("receipt.json"), &receipt)?;
    subject()?;
    seal::closed(&p, pin)?;
    seal::closed(src, pin)?;
    require!(file_hash(&exe)? == binary, "probe changed");
    seal::seal(dest)?;
    seal::freeze(dest)?;
    let digest = file_hash(&dest.join("SHA256SUMS"))?;
    fs::rename(root, g.work.join(format!("finished-{seat}")))?;
    Ok(digest)
}

pub fn first(g: &Gate, args: &[String]) -> R<()> {
    let [seat, p, pin] = args else {
        return Err("seat arguments".into());
    };
    let src = fs::canonicalize(p)?;
    let hash = execute(g, seat, &src, pin, &g.out.join("receipt"))?;
    eprintln!("{seat} receipt: {hash}");
    Ok(())
}
pub fn run(g: &mut Gate, args: &[String]) -> R<()> {
    let [root, b, b_receipt, a, a_receipt] = args else {
        return Err("probe pins required".into());
    };
    let root = fs::canonicalize(root)?;
    let seats = [("bench", b, b_receipt), ("audit", a, a_receipt)];
    let mut subjects = BTreeSet::new();
    for (seat, pin, receipt) in seats {
        let base = regular(&root, seat)?;
        let p = regular(&base, "plan")?;
        let r = regular(&base, "receipt")?;
        let names = plan(g, seat, &p, pin)?;
        seal::closed(&r, receipt)?;
        let doc = read(&r.join("receipt.json"))?;
        require!(
            doc["seat"] == seat
                && doc["plan"] == *pin
                && doc["revision"] == g.revision
                && doc["tree"] == g.tree
                && doc["implementation"] == g.identity
                && doc["artifacts"] == artifacts(&r.join("raw"), &names, &g.identity)?,
            "wrong receipt"
        );
        require!(
            subjects.insert(doc["binary"].to_string()),
            "identical independent binaries"
        );
    }
    for (seat, pin, receipt) in seats {
        let base = root.join(seat);
        let key = format!("probe/{seat}");
        let d = g.artifact(&key)?;
        let digest = execute(g, seat, &base.join("plan"), pin, &d.join("receipt"))?;
        require!(&digest == receipt, "receipt differs: {seat}");
        seal::closed(&base.join("receipt"), receipt)?;
        g.finish(&key, "independent", json!({"plan":pin,"receipt":digest}))?;
    }
    Ok(())
}
