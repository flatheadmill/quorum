//! One detached subject; the existing readers and frozen exhibits supply judgments.
use quorum::{
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape,
};
use serde_json::{Value as V, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::Write,
    path::{Path, PathBuf},
    process::Command,
};

const LOCK: &str = "cf31af4bdbfc6bc289a762b58d93ded66737411fe723fd4c72c0afdc87263713";
const TOOLCHAIN: &str = "1.95.0-aarch64-apple-darwin";
const BASE: &str = "27c4c31e06ec5ffe49324c9bb6ae44c00a25bf07";
const SOURCE: &str = "d2cfecd5b4ac992b26f61d122ac00012bc6b3f6e090367c0924c0b80507051e6";
type R<T> = Result<T, Box<dyn std::error::Error>>;
macro_rules! require {
    ($test:expr,$($reason:tt)*) => { if !$test {return Err(format!($($reason)*).into())} };
}
mod compatibility;
mod controls;
mod fresh_accounts;
mod history;
mod inventory;
mod legacy_reports;
mod native;
mod probes;
mod replacement;
mod seal;
#[cfg(test)]
mod tests;
use seal::{file_hash, hex};

fn output(cmd: &mut Command) -> R<String> {
    let x = cmd.output()?;
    require!(
        x.status.success(),
        "{cmd:?}: {} {}",
        x.status,
        String::from_utf8_lossy(&x.stderr)
    );
    Ok(String::from_utf8(x.stdout)?.trim_end().to_owned())
}
fn git(root: &Path, args: &[&str]) -> R<String> {
    output(Command::new("git").current_dir(root).args(args))
}
fn read(p: &Path) -> R<V> {
    Ok(serde_json::from_slice(
        &fs::read(p).map_err(|e| format!("{}: {e}", p.display()))?,
    )?)
}
fn save(p: &Path, v: &V) -> R<()> {
    fs::write(p, serde_json::to_vec(v)?)?;
    Ok(())
}
fn field<'a>(v: &'a V, k: &str) -> R<&'a str> {
    v[k].as_str()
        .ok_or_else(|| format!("absent string {k}").into())
}

// Bind the exact Git delta (including deletions, modes and old/new object IDs)
// and SHA-256 of every present file, not an exception list of allowed paths.
fn driver_hash(files: &BTreeMap<String, String>, delta: &[u8], pin: &str) -> R<String> {
    require!(
        !delta.is_empty() && !files.is_empty(),
        "empty driver or delta"
    );
    let mut manifest = format!("# {BASE} {}\n", hex(delta));
    for (path, digest) in files {
        seal::relative(path)?;
        manifest.push_str(&format!("{digest}  {path}\n"));
    }
    require!(
        hex(manifest.as_bytes()) == pin,
        "driver differs from out-of-band pin"
    );
    Ok(manifest)
}

fn tools() -> R<V> {
    let mut tools = BTreeMap::new();
    for name in ["git", "tar"] {
        let p = env::split_paths(&env::var_os("PATH").ok_or("missing PATH")?)
            .map(|dir| dir.join(name))
            .find(|f| f.is_file())
            .ok_or("missing tool")?;
        let real = fs::canonicalize(&p)?;
        let version = output(Command::new(&p).arg("--version"))?;
        tools.insert(
            name,
            json!({"path":real,"version":version,"sha256":file_hash(&real)?}),
        );
    }
    Ok(json!(tools))
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Run {
    Seat,
    NoProbes,
    BothProbes,
}

impl Run {
    fn parse(mode: &str, args: &[String]) -> R<Self> {
        match (mode, args) {
            ("seat", [seat, plan, pin])
                if matches!(seat.as_str(), "bench" | "audit")
                    && Path::new(plan).is_absolute()
                    && seal::hash_text(pin) =>
            {
                Ok(Self::Seat)
            }
            ("final", [flag]) if flag == "--no-probes" => Ok(Self::NoProbes),
            ("final", [root, bp, br, ap, ar])
                if Path::new(root).is_absolute()
                    && [bp, br, ap, ar].iter().all(|pin| seal::hash_text(pin)) =>
            {
                Ok(Self::BothProbes)
            }
            _ => Err("bad mode or pins".into()),
        }
    }

    fn probes(self) -> &'static str {
        match self {
            Self::NoProbes => "none",
            Self::Seat => "seat-only",
            Self::BothProbes => "bench+audit",
        }
    }
}

struct Gate {
    root: PathBuf,
    inputs: PathBuf,
    bundles: BTreeMap<String, PathBuf>,
    out: PathBuf,
    work: PathBuf,
    identity: V,
    tree: String,
    revision: String,
    todo: BTreeMap<String, String>,
    invocation: Run,
    q: PathBuf,
}
impl Gate {
    fn bundle(&self, name: &str) -> &Path {
        &self.bundles[name]
    }
    fn expect(&mut self, key: String, source: String) -> R<()> {
        seal::relative(&key)?;
        require!(
            self.todo.insert(key.clone(), source).is_none(),
            "duplicate obligation {key}"
        );
        Ok(())
    }
    fn finish(&mut self, key: &str, layer: &str, result: V) -> R<()> {
        let source = self
            .todo
            .get(key)
            .ok_or_else(|| format!("duplicate or unexpected {key}"))?;
        require!(
            source == layer,
            "wrong layer for {key}: {layer} not {source}"
        );
        let mut f = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.out.join("results.jsonl"))?;
        writeln!(f, "{}", json!({"key":key,"source":source,"result":result}))?;
        self.todo.remove(key);
        Ok(())
    }
    fn complete(&self) -> R<()> {
        require!(
            self.todo.is_empty(),
            "missing {} witnesses",
            self.todo.len()
        );
        let expected: BTreeMap<String, String> =
            serde_json::from_slice(&fs::read(self.out.join("inventory.json"))?)?;
        let mut actual = BTreeMap::new();
        for line in fs::read_to_string(self.out.join("results.jsonl"))?.lines() {
            let r: V = serde_json::from_str(line)?;
            let id = field(&r, "key")?.to_string();
            require!(
                actual
                    .insert(id, field(&r, "source")?.to_string())
                    .is_none(),
                "duplicate witness on disk"
            );
        }
        require!(expected == actual, "sealed inventory and receipts disagree");
        Ok(())
    }
    fn artifact(&self, key: &str) -> R<PathBuf> {
        seal::relative(key)?;
        let dir = self.out.join(key);
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }
    fn check_subject(&self) -> R<V> {
        let root = &self.root;
        require!(
            git(root, &["rev-parse", "HEAD"])? == self.revision
                && git(root, &["rev-parse", "HEAD^{tree}"])? == self.tree,
            "changed subject"
        );
        require!(
            git(root, &["rev-parse", "--abbrev-ref", "HEAD"])? == "HEAD",
            "not detached"
        );
        require!(
            file_hash(&root.join("Cargo.lock"))? == LOCK
                && env::var("RUSTUP_TOOLCHAIN")? == TOOLCHAIN
                && seal::source(root)? == SOURCE,
            "wrong subject lock, toolchain or product"
        );
        let dirty = git(root, &["status", "--porcelain", "--untracked-files=all"])?;
        require!(dirty.is_empty(), "changed checkout: {dirty}");
        let imp = json!({"crate_name":"quorum","version":"0.1.0","dirty":false,"revision":self.revision,"source_sha256":SOURCE});
        require!(
            self.identity == imp,
            "wrong linked implementation {} != {imp}",
            self.identity
        );
        // Cargo.lock of the isolated runner must not select a second dependency graph.
        let lock = fs::read_to_string("Cargo.lock")?;
        let tool = fs::read_to_string("tools/recorded-time-custody/Cargo.lock")?;
        let mut sections = tool
            .split("[[package]]")
            .filter(|s| !s.contains("name = \"recorded-time-custody\""));
        require!(
            sections.by_ref().eq(lock.split("[[package]]")),
            "runner lock differs from subject"
        );
        let mut hashes = BTreeMap::new();
        for s in git(root, &["ls-files"])?.lines() {
            seal::relative(s)?;
            let file = root.join(s);
            require!(
                fs::canonicalize(&file)? == file && file.is_file(),
                "not a regular committed file: {s}"
            );
            hashes.insert(s.to_string(), file_hash(&file)?);
        }
        let delta = Command::new("git")
            .current_dir(root)
            .args([
                "diff-tree",
                "-r",
                "--no-commit-id",
                "--no-abbrev",
                "--no-renames",
                "--raw",
                BASE,
                "HEAD",
            ])
            .output()?;
        require!(
            delta.status.success() && delta.stdout == fs::read(self.out.join("reviewed.delta"))?,
            "changed reviewed delta"
        );
        let pin = env::var("CUSTODY_DRIVER_SHA256")?;
        let manifest = driver_hash(&hashes, &delta.stdout, &pin)?;
        require!(
            fs::read_to_string(self.out.join("driver.sha256"))? == manifest,
            "changed launcher manifest"
        );
        Ok(
            json!({"implementation":imp,"tree":self.tree,"files":hashes,"driver_sha256":pin,"tools":tools()?,
            "quorum":file_hash(&self.q)?,"runner":file_hash(&env::current_exe()?)?,
            "toolchain":output(Command::new("rustc").arg("-vV"))?,"cargo":output(Command::new("cargo").arg("-V"))?,
            "profile":"release","review_only":false}),
        )
    }
    fn run(&mut self, args: &[String]) -> R<()> {
        let id = self.check_subject()?;
        save(&self.out.join("subject.json"), &id)?;
        if self.invocation == Run::Seat {
            probes::first(self, args)?;
            require!(self.check_subject()? == id, "changed subject");
            return Ok(());
        }
        seal::sources(self)?;
        let claims = inventory::plan(self)?;
        save(&self.out.join("inventory.json"), &json!(self.todo))?;
        eprintln!("{} expected witnesses; checking tests", self.todo.len());
        inventory::tests(self)?;
        history::legacy(self)?;
        controls::run(self)?;
        native::run(self, &claims)?;
        history::paired(self)?;
        if self.invocation == Run::BothProbes {
            probes::run(self, args)?;
        }
        self.complete()?;
        require!(
            self.check_subject()? == id,
            "candidate or executable changed"
        );
        seal::sources(self)?;
        Ok(())
    }
}

fn main() -> R<()> {
    let a: Vec<_> = env::args().skip(1).collect();
    if a.first().is_some_and(|arg| arg == "replacement") {
        return replacement::command(&a[1..]);
    }
    require!(
        a.len() >= 5,
        "use scripts/check-recorded-time-and-progress.sh"
    );
    let root = env::current_dir()?;
    let inputs = fs::canonicalize(&a[1])?;
    let out = fs::canonicalize(&a[2])?;
    let work = fs::canonicalize(&a[3])?;
    let mut bundles = BTreeMap::new();
    for row in include_str!("../bundles.tsv").lines() {
        let (key, path) = row.split_once('\t').ok_or("bundle row")?;
        seal::relative(path)?;
        require!(
            bundles.insert(key.to_owned(), inputs.join(path)).is_none(),
            "duplicate source"
        );
    }
    let mut g = Gate {
        revision: a[0].clone(),
        tree: git(&root, &["rev-parse", "HEAD^{tree}"])?,
        q: root.join("target/release/quorum"),
        root,
        inputs,
        bundles,
        work,
        out,
        identity: json!(tape::Implementation::current()),
        invocation: Run::parse(&a[4], &a[5..])?,
        todo: BTreeMap::new(),
    };
    let r = g.run(&a[5..]);
    save(&g.out.join("not-run-or-blocked.json"), &json!(g.todo))?;
    let state = match &r {
        Ok(()) if g.invocation == Run::Seat => "seat-only",
        Ok(()) => "reproduced",
        Err(_) => "blocked",
    };
    save(
        &g.out.join("result.json"),
        &json!({"state":state,"probes":g.invocation.probes(),"acceptance":"not assessed","revision":g.revision,"error":r.as_ref().err().map(|e|e.to_string())}),
    )?;
    seal::seal(&g.out)?;
    eprintln!(
        "{state} (probes: {}): {}  SHA256SUMS",
        g.invocation.probes(),
        file_hash(&g.out.join("SHA256SUMS"))?
    );
    r
}
