//! Structural regressions on fresh account counterexamples. No historical
//! verdicts are inferred here and payload keys are not report citations.
use super::*;

fn list<'a>(v: &'a V, k: &str) -> R<&'a [V]> {
    v[k].as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| format!("missing array {k}").into())
}

fn line(v: &V, limit: usize) -> R<usize> {
    let n = v.as_u64().ok_or("non-integer citation")?;
    require!(
        n > 0 && n <= limit as u64,
        "citation {n} outside 1..={limit}"
    );
    Ok(n as usize)
}

fn visit(v: &V, limit: usize, findings: &BTreeSet<&str>) -> R<()> {
    match v {
        V::Array(a) => {
            for item in a {
                visit(item, limit, findings)?;
            }
        }
        V::Object(m) => {
            for (key, item) in m {
                match key.as_str() {
                    "value" | "values" | "entry" | "message" | "record" | "error" => continue,
                    "line"
                    | "first_line"
                    | "boundary_line"
                    | "desire_line"
                    | "close_line"
                    | "attempt_line"
                    | "result_line"
                    | "save_line"
                    | "first_quorum_line"
                    | "request_dispatch_line"
                    | "parent_input_line"
                    | "send_attempt_line"
                    | "send_result_line"
                    | "send_desire_line"
                    | "allocation_line"
                    | "first_desire_line"
                    | "input_line"
                    | "first_relevant_line"
                    | "blocking_refusal_line"
                    | "header_line"
                    | "report_dispatch_line"
                    | "send_admission_line"
                        if !item.is_null() =>
                    {
                        line(item, limit)?;
                    }
                    "support"
                    | "counterevidence"
                    | "occurrence_lines"
                    | "dispatch_lines"
                    | "drop_lines"
                    | "save_lines"
                    | "quorum_lines"
                    | "report_lines"
                    | "lines"
                    | "conflict_lines"
                    | "report_dispatch_lines"
                    | "frozen_report_dispatch_lines" => {
                        for n in list(v, key)? {
                            line(n, limit)?;
                        }
                    }
                    "gaps" => {
                        for id in list(v, key)? {
                            require!(
                                id.as_str().is_some_and(|s| findings.contains(s)),
                                "unknown gap: {id}"
                            );
                        }
                    }
                    "verdict" => require!(
                        matches!(
                            item.as_str(),
                            Some("established" | "violated" | "pending" | "indeterminate")
                        ),
                        "unknown verdict: {item}"
                    ),
                    _ => visit(item, limit, findings)?,
                }
            }
        }
        _ => (),
    }
    Ok(())
}

fn bounded(v: &V, boundary: usize) -> R<()> {
    for k in ["support", "counterevidence"] {
        for n in list(v, k)? {
            line(n, boundary)?;
        }
    }
    Ok(())
}

// Join directly to the JSON rows, without the tape reader. Value equality
// distinguishes integers from floats but equates signed floating zeroes.
fn audit(report: &V, data: &[u8]) -> R<()> {
    require!(
        report["schema_version"] == 1 && report["source_sha256"] == hex(data),
        "wrong report schema or source"
    );
    list(report, "attempts")?;
    let limit = report["world"]["valid_rows"]
        .as_u64()
        .ok_or("missing valid prefix")? as usize;
    // A rejected suffix (including a rejected first line) is not evidence.
    let rows = data
        .split_inclusive(|b| *b == b'\n')
        .take(limit)
        .map(serde_json::from_slice)
        .collect::<Result<Vec<V>, _>>()?;
    require!(rows.len() == limit, "short valid prefix");
    let findings = list(report, "interpretation_findings")?
        .iter()
        .map(|v| field(v, "id"))
        .collect::<R<BTreeSet<_>>>()?;
    visit(report, limit, &findings)?;
    for choice in list(report, "choices")? {
        let witnesses = list(choice, "first_support")?;
        let mut members = BTreeSet::new();
        let mut last = 0;
        for w in witnesses {
            let n = line(&w["save_line"], limit)?;
            let row = &rows[n - 1];
            let record = &row["record"];
            require!(
                row["what"] == "result"
                    && row["why"] == "save"
                    && row["outcome"] == "fulfilled"
                    && row["node"] == w["acceptor"]
                    && members.insert(row["node"].as_i64().ok_or("missing acceptor")?)
                    && record["record"] == "accepted"
                    && ["slot", "ballot", "value"]
                        .iter()
                        .all(|k| record.get(k).is_some_and(|v| choice.get(k) == Some(v))),
                "not a distinct matching fulfilled acceptance at {n}"
            );
            last = last.max(n);
        }
        require!(
            last > 0 && choice["quorum"] == witnesses.len() && choice["first_quorum_line"] == last,
            "wrong first quorum"
        );
    }
    for claim in list(report, "claims")? {
        let attempt = claim["effect"]
            .get("attempt_line")
            .ok_or("missing claim effect")?;
        if attempt.is_null() {
            require!(
                claim.get("local_basis") == Some(&V::Null)
                    && claim.get("transitive_support") == Some(&V::Null)
                    && list(claim, "choice_at_boundary")?.is_empty()
                    && list(claim, "choices_seen_later")?.is_empty(),
                "evidence for an unadmitted claim"
            );
        } else {
            let n = line(attempt, limit)?;
            require!(rows[n - 1]["what"] == "attempt", "not a claim admission");
            for key in ["local_basis", "transitive_support"] {
                require!(claim[key]["boundary_line"] == n, "wrong claim boundary");
                bounded(&claim[key], n)?;
            }
        }
    }
    for p in list(report, "obligations")? {
        let n = line(&p["boundary_line"], limit)?;
        bounded(p, n)?;
        let deps = if p.get("unavailable_premises").is_some() {
            list(p, "unavailable_premises")?
        } else {
            &[]
        };
        require!(
            field(p, "verdict")? != "indeterminate"
                || !deps.is_empty()
                || !list(p, "gaps")?.is_empty(),
            "unlocated uncertainty"
        );
        for dep in deps {
            bounded(dep, n)?;
            require!(
                !field(dep, "premise")?.is_empty()
                    && (!list(dep, "support")?.is_empty()
                        || !list(dep, "counterevidence")?.is_empty()
                        || !list(dep, "gaps")?.is_empty()),
                "unlocated dependency"
            );
        }
    }
    Ok(())
}

// Case selection comes from the authenticated inventory, never from target.
// Only the labels carry over. In particular, some writers now emit schema 2.
const DIR: &str = "target/paxos-account-evidence";

fn cases(index: &V) -> R<BTreeSet<PathBuf>> {
    let mut paths = BTreeSet::new();
    for c in list(index, "account_cases")? {
        if let Some(name) = field(c, "id")?.strip_prefix("counterexample/") {
            let path = Path::new(DIR).join(name);
            require!(
                name.ends_with(".jsonl")
                    && !name.contains('/')
                    && path == Path::new(field(c, "input")?)
                    && paths.insert(path),
                "bad counterexample label {name}"
            );
        }
    }
    require!(paths.len() == 161, "wrong counterexample count");
    Ok(paths)
}

// In the working checkout discard only the specific tapes and sidecars
// the tests must recreate. Custody starts with a fresh detached target.
pub(super) fn prepare(index: &V) -> R<()> {
    let dir = Path::new(DIR);
    require!(
        !dir.is_symlink() && (!dir.try_exists()? || dir.is_dir()),
        "aliased {DIR}"
    );
    let mut stale = vec![];
    for tape in cases(index)? {
        for path in [tape.with_extension("report.json"), tape] {
            require!(
                !path.is_symlink() && (!path.try_exists()? || path.is_file()),
                "aliased {}",
                path.display()
            );
            if path.is_file() {
                stale.push(path);
            }
        }
    }
    for path in stale {
        fs::remove_file(path)?;
    }
    Ok(())
}

fn continued(report: &V) -> R<()> {
    let choices = list(report, "choices")?;
    let claims = list(report, "claims")?;
    require!(
        choices.len() == 2 && claims.len() == 2,
        "wrong continued campaign"
    );
    for (i, value, n) in [(0, "higher", 193), (1, "waiting-client", 226)] {
        let (c, claim) = (&choices[i], &claims[i]);
        require!(
            c["slot"] == i
                && c["value"] == value
                && c["first_quorum_line"] == n
                && claim["slot"] == i
                && claim["local_basis"]["verdict"] == "established"
                && claim["transitive_support"]["verdict"] == "established",
            "changed continued campaign at slot {i}"
        );
    }
    Ok(())
}

// The fault control is a test output, not a public scenario. Its writer
// checks the five violations; retain the covered, empty start independently.
fn faulty(report: &V, data: &[u8]) -> R<()> {
    let header: V =
        serde_json::from_slice(data.split(|b| *b == b'\n').next().ok_or("missing header")?)?;
    let rows = data.split_inclusive(|b| *b == b'\n').count();
    let world = &report["world"];
    require!(
        report["interpretation"] == "replacement-without-borrowed-memory/1"
            && world["error"].is_null()
            && world["stopped"].is_null()
            && world["valid_rows"] == rows
            && world["total_rows"] == rows
            && world["valid_prefix_bytes"] == data.len()
            && list(report, "interpretation_findings")?.is_empty(),
        "incomplete Duel control"
    );
    let nodes = list(&report["coverage"], "nodes")?;
    require!(
        nodes.len() == 3
            && report["coverage"]["header_acceptors"] == json!([0, 1, 2])
            && nodes.iter().enumerate().all(|(i, n)| n["node"] == i
                && n["contract"] == "covered"
                && n["initial_state_known"] == true
                && n["header_acceptor"] == true
                && header["nodes"][i]["config"]["initial_state"] == "empty"),
        "wrong Duel control coverage"
    );
    Ok(())
}

fn check_one(binary: &Path, tape: &Path) -> R<()> {
    let data = fs::read(tape)?;
    let report = quorum::paxos_account::examine(&data);
    audit(&report, &data)?;
    if tape.ends_with("campaign-contradiction-later-knowledge.jsonl") {
        continued(&report)?;
    }
    let mut pretty = serde_json::to_vec_pretty(&report)?;
    if tape == Path::new(replacement::FAULT) {
        faulty(&report, &data)?;
    } else {
        require!(
            !tape.with_extension("report.json").is_symlink()
                && fs::read(tape.with_extension("report.json"))? == pretty,
            "test report differs"
        );
    }
    pretty.push(b'\n');
    // Compare independent processes, retaining all whitespace in both forms.
    for (opts, expected) in [
        (&["--json"][..], pretty),
        (&[][..], quorum::paxos_account::human(&report).into_bytes()),
    ] {
        let result = Command::new(binary)
            .env_clear()
            .arg("paxos-account")
            .arg(tape)
            .args(opts)
            .output()?;
        require!(
            result.status.success()
                && result.stderr.is_empty()
                && !expected.is_empty()
                && result.stdout == expected,
            "fresh CLI mismatch {opts:?}"
        );
    }
    Ok(())
}

pub(super) fn check(index: &V, binary: &Path) -> R<()> {
    let expected = cases(index)?;
    let mut actual = BTreeSet::new();
    require!(!Path::new(DIR).is_symlink(), "aliased {DIR}");
    for f in fs::read_dir(DIR)? {
        let f = f?;
        if f.path().extension().is_some_and(|s| s == "jsonl") {
            require!(f.file_type()?.is_file(), "not a regular counterexample");
            actual.insert(f.path());
        }
    }
    require!(
        actual == expected,
        "wrong fresh counterexamples: {:?}",
        actual.symmetric_difference(&expected).collect::<Vec<_>>()
    );
    for tape in expected {
        check_one(binary, &tape).map_err(|e| format!("{}: {e}", tape.display()))?;
    }
    check_one(binary, Path::new(replacement::FAULT))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_are_distinct_and_stop_at_the_valid_prefix() -> R<()> {
        let data=br#"{"what":"result","why":"save","outcome":"fulfilled","node":1,"record":{"record":"accepted","slot":0,"ballot":[1,0],"value":{"line":-0.0}}}
{"what":"attempt"}
rejected suffix
"#;
        let basis = json!({"boundary_line":2,"support":[1],"counterevidence":[]});
        let witness = json!({"save_line":1,"acceptor":1});
        let good = json!({
            "schema_version":1,"source_sha256":hex(data),"world":{"valid_rows":2},
            "interpretation_findings":[{"id":"gap"}],"attempts":[],
            "choices":[{"quorum":1,"first_quorum_line":1,"first_support":[witness],
                "slot":0,"ballot":[1,0],"value":{"line":0.0}}],
            "claims":[{"effect":{"attempt_line":2},"local_basis":basis,"transitive_support":basis}],
            "obligations":[{"boundary_line":1,"verdict":"indeterminate","support":[],"counterevidence":[],
                "gaps":[],"unavailable_premises":[{"premise":"cause","support":[1],"counterevidence":[],"gaps":["gap"]}]}]
        });
        audit(&good, data)?;
        for (key, invalid) in [
            ("/choices/0/value/line", json!(0)),
            ("/choices/0/first_quorum_line", json!(2)),
            ("/choices/0/first_support/0/save_line", json!(3)),
            ("/claims/0/effect/attempt_line", V::Null),
            ("/claims/0/effect/attempt_line", json!(1)),
            ("/claims/0/local_basis/support", json!([true])),
            ("/obligations/0/verdict", json!("unknown")),
            ("/obligations/0/unavailable_premises", json!([])),
            (
                "/obligations/0/unavailable_premises/0/gaps",
                json!(["missing"]),
            ),
            ("/obligations/0/unavailable_premises/0/support", json!([2])),
            ("/obligations/0/counterevidence", json!([0])),
        ] {
            let mut bad = good.clone();
            *bad.pointer_mut(key).unwrap() = invalid;
            assert!(audit(&bad, data).is_err(), "{key}");
        }
        let mut bad = good;
        bad["choices"][0]["quorum"] = json!(2);
        bad["choices"][0]["first_support"] = json!([witness, witness]);
        assert!(audit(&bad, data).is_err());
        Ok(())
    }
}
