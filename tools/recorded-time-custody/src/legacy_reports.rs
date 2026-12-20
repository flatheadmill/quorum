//! Re-run the current account. The historical reports are only byte standards;
//! the four accepted judgments are retained, not inferred from these runs.
use super::*;
use quorum::paxos_account;

pub(super) const PIN: &str = "c1e1a171510eb3b3fa766236b71c5f236219226e2d52716435f2484e9ecbe85e";
const GROUPS: [(&str, usize); 2] = [("account_cases", 218), ("duel_cases", 7)];

struct Oracle {
    root: PathBuf,
    members: BTreeSet<String>,
}

impl Oracle {
    fn member(&self, case: &V, key: &str) -> R<Vec<u8>> {
        let name = field(case, key)?;
        require!(self.members.contains(name), "unsealed member: {name}");
        let bytes = fs::read(self.root.join(name))?;
        require!(hex(&bytes) == case["sha256"][key], "wrong {key}: {name}");
        Ok(bytes)
    }

    fn judgments(&self, inventory: &V) -> R<V> {
        let hashes = inventory["accepted_judgment_hashes"]
            .as_object()
            .ok_or("no accepted judgments")?;
        require!(hashes.len() == 4, "wrong accepted judgment count");
        let mut retained = json!({});
        for (name, digest) in hashes {
            let mut paths = vec![];
            for path in &self.members {
                if Path::new(path).ends_with(name) && file_hash(&self.root.join(path))? == *digest {
                    paths.push(path);
                }
            }
            require!(!paths.is_empty(), "missing accepted judgment: {name}");
            retained[name] = json!({
                "sha256":digest, "retained_paths":paths,
                "status":"immutable accepted judgment revalidated",
            });
        }
        Ok(retained)
    }

    fn compare(&self, binary: &Path, output: &Path, group: &str, i: usize, case: &V) -> R<V> {
        let id = field(case, "id")?;
        let input = field(case, "input")?;
        let bytes = self.member(case, "input")?;
        let source = self.root.join(input);
        let relative = format!("{group}/{i:03}");
        let dir = output.join(&relative);
        fs::create_dir(&dir)?;
        fs::write(dir.join("input.jsonl"), &bytes)?;

        // The account has no build stamp. Check the CLI against the linked
        // reader on the original bytes, not just against a known answer.
        let account = paxos_account::examine(&bytes);
        let mut reports = json!({});
        for (kind, file, rendered) in [
            (
                "json_report",
                "report.json",
                format!("{}\n", serde_json::to_string_pretty(&account)?),
            ),
            ("human_report", "human.txt", paxos_account::human(&account)),
        ] {
            let mut argv = vec![
                binary.to_str().ok_or("non-UTF8 binary path")?,
                "paxos-account",
                source.to_str().ok_or("non-UTF8 oracle path")?,
            ];
            if kind == "json_report" {
                argv.push("--json");
            }
            let run = Command::new(binary)
                .args(&argv[1..])
                .env_clear()
                .current_dir(output.join(".work"))
                .output()?;
            require!(
                run.status.success() && run.stderr.is_empty(),
                "{argv:?}: {}: {}",
                run.status,
                String::from_utf8_lossy(&run.stderr)
            );
            require!(
                run.stdout == rendered.as_bytes(),
                "CLI differs from linked account: {id} {kind}"
            );
            require!(
                run.stdout == self.member(case, kind)?,
                "complete legacy report changed: {id} {kind}"
            );
            fs::write(dir.join(file), &run.stdout)?;
            reports[kind] = json!({
                "path":format!("{relative}/{file}"), "sha256":hex(&run.stdout),
                "byte_identical":true, "argv":argv, "returncode":run.status.code(),
            });
        }
        Ok(json!({
            "group":group, "id":id, "input":input, "source_sha256":hex(&bytes), "reports":reports,
        }))
    }
}

// Only the comparison receipt uses the old helper's ASCII-escaped JSON.
// The two account reports above are always raw stdout, including final LFs.
pub(super) fn receipt(value: &V) -> R<String> {
    use std::fmt::Write;
    let mut text = String::new();
    for unit in serde_json::to_string_pretty(value)?.encode_utf16() {
        if unit < 127 {
            text.push(unit as u8 as char);
        } else {
            write!(text, "\\u{unit:04x}")?;
        }
    }
    text.push('\n');
    Ok(text)
}

pub(super) fn summary(result: &V) -> R<String> {
    require!(
        result["complete_reports_equal"] == 450
            && result["accepted_judgments"].as_object().map(|m| m.len()) == Some(4),
        "old judgments changed"
    );
    Ok(format!(
        "Legacy compatibility: {} account + {} Duel inputs; all {} complete reports byte-identical; four accepted judgment hashes unchanged.",
        result["account_cases"], result["duel_cases"], result["complete_reports_equal"]
    ))
}

/// The caller supplies a freshly built, independently identified CLI and
/// a new directory name under an existing, disjoint parent.
pub(super) fn regenerate(oracle: &Path, output: &Path, binary: &Path, binary_hash: &str) -> R<V> {
    let root = fs::canonicalize(oracle)?;
    let members = seal::closed(&root, PIN)?;
    require!(members.len() == 1049 + 1, "wrong oracle member count");
    let inventory = fs::read(root.join("snapshot-inventory.json"))?;
    let index: V = serde_json::from_slice(&inventory)?;
    for (group, n) in GROUPS {
        require!(
            index[group].as_array().map(Vec::len) == Some(n),
            "wrong {group}"
        );
    }
    let oracle = Oracle { root, members };
    let judgments = oracle.judgments(&index)?;
    let binary = fs::canonicalize(binary)?;
    require!(
        !binary.starts_with(&oracle.root) && binary.is_file() && file_hash(&binary)? == binary_hash,
        "wrong account binary"
    );
    let output = std::path::absolute(output)?;
    let parent = fs::canonicalize(output.parent().ok_or("no output parent")?)?;
    require!(!parent.starts_with(&oracle.root), "output inside oracle");
    let output = parent.join(output.file_name().ok_or("no output name")?);
    fs::create_dir(&output)?;
    fs::create_dir(output.join(".work"))?;
    let mut comparisons = vec![];
    for (group, _) in GROUPS {
        fs::create_dir(output.join(group))?;
        for (i, case) in index[group].as_array().unwrap().iter().enumerate() {
            comparisons.push(oracle.compare(&binary, &output, group, i, case)?);
        }
    }
    fs::remove_dir(output.join(".work"))?;
    require!(file_hash(&binary)? == binary_hash, "account binary changed");
    seal::closed(&oracle.root, PIN)?;
    let result = json!({
        "oracle_manifest_sha256":PIN, "inventory_sha256":hex(&inventory),
        "account_cases":GROUPS[0].1, "duel_cases":GROUPS[1].1,
        "complete_reports_equal":comparisons.len()*2,
        "accepted_judgments":judgments, "comparisons":comparisons,
    });
    fs::write(output.join("comparison.json"), receipt(&result)?)?;
    Ok(result)
}

#[cfg(test)]
#[path = "legacy_reports_tests.rs"]
mod tests;
