//! Digests describe bytes, not a directory name or a build label.
use super::*;
use sha2::{Digest, Sha256};
use std::io::{Read, Write};

pub fn hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub fn file_hash(p: &Path) -> R<String> {
    let mut h = Sha256::new();
    let mut f = fs::File::open(p).map_err(|e| format!("{}: {e}", p.display()))?;
    std::io::copy(&mut f, &mut h)?;
    Ok(format!("{:x}", h.finalize()))
}
pub fn hash_text(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}
pub fn relative(s: &str) -> R<()> {
    require!(
        !s.contains(['\n', '\r', '\t', '\\'])
            && s.split('/').all(|x| !matches!(x, "" | "." | "..")),
        "unsafe relative path {s:?}"
    );
    Ok(())
}
pub fn files(root: &Path) -> R<BTreeSet<String>> {
    let mut result = BTreeSet::new();
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        for f in fs::read_dir(dir)? {
            let f = f?;
            let ty = f.file_type()?;
            let p = f.path();
            if ty.is_dir() {
                dirs.push(p);
                continue;
            }
            require!(ty.is_file(), "not a regular file: {}", p.display());
            let name = p.strip_prefix(root)?.to_str().ok_or("non-UTF8 path")?;
            relative(name)?;
            result.insert(name.into());
        }
    }
    Ok(result)
}
pub fn verify(root: &Path, manifest: &str) -> R<BTreeSet<String>> {
    let base = fs::canonicalize(root)?;
    let mut names = BTreeSet::new();
    for line in manifest.lines() {
        let (digest, raw) = line.split_once("  ").ok_or("malformed checksum row")?;
        let name = raw.strip_prefix("./").unwrap_or(raw);
        relative(name)?;
        require!(
            hash_text(digest) && names.insert(name.to_string()),
            "invalid digest or duplicate path {name}"
        );
        let p = base.join(name);
        require!(
            fs::canonicalize(&p)? == p && p.is_file() && file_hash(&p)? == digest,
            "input mismatch: {}",
            p.display()
        );
    }
    require!(!names.is_empty(), "empty manifest");
    Ok(names)
}
pub fn closed(root: &Path, pin: &str) -> R<BTreeSet<String>> {
    let list = fs::read_to_string(root.join("SHA256SUMS"))?;
    require!(hex(list.as_bytes()) == pin, "wrong seal {}", root.display());
    let mut names = verify(root, &list)?;
    require!(
        names.insert("SHA256SUMS".into()) && names == files(root)?,
        "file set changed: {}",
        root.display()
    );
    Ok(names)
}
pub fn freeze(root: &Path) -> R<()> {
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        for f in fs::read_dir(&dir)? {
            let p = f?.path();
            if p.is_dir() {
                dirs.push(p);
            } else {
                readonly(&p)?;
            }
        }
        readonly(&dir)?;
    }
    Ok(())
}
fn readonly(p: &Path) -> R<()> {
    let mut perms = fs::metadata(p)?.permissions();
    perms.set_readonly(true);
    fs::set_permissions(p, perms)?;
    Ok(())
}
pub fn seal(root: &Path) -> R<()> {
    let names = files(root)?;
    let mut sums = fs::File::create_new(root.join("SHA256SUMS"))?;
    for name in names {
        writeln!(sums, "{}  {name}", file_hash(&root.join(&name))?)?;
    }
    sums.sync_all()?;
    Ok(())
}

// Same path ordering and length domain as the subject's build.rs.
pub fn source(root: &Path) -> R<String> {
    let mut paths: Vec<PathBuf> = files(&root.join("src"))?
        .iter()
        .map(|n| Path::new("src").join(n))
        .collect();
    paths.extend(["Cargo.lock", "Cargo.toml", "build.rs"].map(PathBuf::from));
    paths.sort();
    let mut h = Sha256::new();
    for p in paths {
        let mut b = vec![];
        fs::File::open(root.join(&p))?.read_to_end(&mut b)?;
        h.update(p.to_str().ok_or("source path")?);
        h.update([0]);
        h.update((b.len() as u64).to_le_bytes());
        h.update(&b);
    }
    Ok(format!("{:x}", h.finalize()))
}

pub fn sources(g: &Gate) -> R<()> {
    let pins = include_str!("../sources.sha256");
    let names = verify(&g.inputs, pins)?;
    let mut covered = BTreeSet::new();
    for s in names.iter().filter(|s| s.ends_with("/SHA256SUMS")) {
        let p = g.inputs.join(s);
        let d = p.parent().unwrap();
        let members = verify(d, &fs::read_to_string(&p)?)?;
        if g.bundles.values().any(|v| v == d) {
            require!(
                members
                    .into_iter()
                    .chain(["SHA256SUMS".to_string()])
                    .collect::<BTreeSet<_>>()
                    == files(d)?,
                "unlisted file in {}",
                d.display()
            );
        }
        covered.insert(d.to_path_buf());
    }
    for d in g.bundles.values() {
        require!(covered.contains(d), "unsealed bundle {}", d.display());
    }
    verify(Path::new("."), include_str!("../helpers.sha256"))?;
    verify(
        Path::new("."),
        &fs::read_to_string(g.bundle("tests").join("tests.sha256"))?,
    )?;
    fs::write(g.out.join("sources.sha256"), pins)?;
    Ok(())
}
pub fn extract(src: &Path, dest: &Path) -> R<()> {
    // Only called for reviewed, pinned inputs. No archived executable is used.
    let list = output(Command::new("tar").arg("tf").arg(src))?;
    let names = archive_names(&list)?;
    let types = output(Command::new("tar").arg("tvf").arg(src))?;
    require!(
        types.lines().count() == list.lines().count(),
        "archive listing changed"
    );
    // The frozen c24 tar preserves Cargo's object-file hardlinks. Only
    // that exact archive may link to an earlier regular member inside it.
    let legacy =
        file_hash(src)? == "0ee08cf304210bd1e3d2db7813ca957e8827ce2d7aabb1dd01255166ef981efb";
    let mut regular = BTreeSet::new();
    let mut links = 0;
    for (name, entry) in list.lines().zip(types.lines()) {
        if entry.starts_with('-') {
            regular.insert(name);
        } else if legacy && entry.starts_with('h') {
            let (_, target) = entry.rsplit_once(" link to ").ok_or("hardlink target")?;
            require!(
                name.starts_with("external-probes/")
                    && target.starts_with("external-probes/")
                    && regular.contains(target),
                "external hardlink"
            );
            links += 1;
        } else {
            require!(entry.starts_with('d'), "link or special archive member");
        }
    }
    require!(
        links == if legacy { 575 } else { 0 },
        "unexpected archive hardlinks"
    );
    fs::create_dir(dest)?;
    output(
        Command::new("tar")
            .args(["-xf"])
            .arg(src)
            .arg("-C")
            .arg(dest),
    )?;
    require!(
        files(dest)? == names,
        "unexpected archive entries {}",
        src.display()
    );
    Ok(())
}
pub(super) fn archive_names(list: &str) -> R<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for raw in list.lines() {
        require!(!raw.starts_with('/'), "absolute archive name");
        let name = raw.trim_start_matches("./").trim_end_matches('/');
        if name.is_empty() {
            continue;
        }
        relative(name)?;
        if !raw.ends_with('/') {
            require!(
                names.insert(name.to_string()),
                "duplicate archive file {name}"
            );
        }
    }
    Ok(names)
}
