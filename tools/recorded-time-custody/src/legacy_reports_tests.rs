use super::*;

fn scratch(label: &str) -> R<PathBuf> {
    let root = env::temp_dir().join(format!("reports-{}-{label}", std::process::id()));
    fs::create_dir(&root)?;
    Ok(fs::canonicalize(root)?)
}

#[test]
fn receipt_escapes_paths_but_keeps_a_final_lf() -> R<()> {
    assert_eq!(
        receipt(&json!("é🦆\u{7f}"))?,
        "\"\\u00e9\\ud83e\\udd86\\u007f\"\n"
    );
    Ok(())
}

#[test]
fn no_self_pinning_or_substitute_judgment() -> R<()> {
    assert!(include_str!("../sources.sha256").lines().any(
        |line| line == format!("{PIN}  replacement-compatibility-a181ae7-89df22ed/SHA256SUMS")
    ));
    let root = scratch("judgments")?;
    let mut index = json!({"accepted_judgment_hashes":{}});
    let hashes = &mut index["accepted_judgment_hashes"];
    for name in ["one", "two", "three", "four"] {
        fs::write(root.join(name), name)?;
        hashes[name] = json!(hex(name.as_bytes()));
    }
    seal::seal(&root)?;
    let output = root.join("new");
    assert!(
        regenerate(&root, &output, &root, "")
            .unwrap_err()
            .to_string()
            .contains("wrong seal")
    );
    assert!(!output.exists());
    let oracle = Oracle {
        members: seal::files(&root)?,
        root,
    };
    let retained = oracle.judgments(&index)?;
    assert_eq!(retained["one"]["retained_paths"], json!(["one"]));
    index["accepted_judgment_hashes"]["one"] = json!(hex(b"two"));
    assert!(oracle.judgments(&index).is_err());
    index["accepted_judgment_hashes"]
        .as_object_mut()
        .unwrap()
        .remove("one");
    assert!(oracle.judgments(&index).is_err());
    fs::remove_dir_all(oracle.root)?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn neither_an_answer_key_nor_two_matching_current_readers_suffice() -> R<()> {
    use std::os::unix::fs::PermissionsExt;
    let out = scratch("agreement")?;
    for dir in ["oracle", "cases", ".work"] {
        fs::create_dir(out.join(dir))?;
    }
    let root = out.join("oracle");
    let account = paxos_account::examine(b"");
    let json = format!("{}\n", serde_json::to_string_pretty(&account)?);
    let human = paxos_account::human(&account);
    fs::write(root.join("tape"), b"")?;
    fs::write(root.join("json"), &json)?;
    fs::write(root.join("human"), &human)?;
    fs::write(root.join("tape.json"), &json)?;
    fs::write(root.join("tape.human"), &human)?;
    let mut case = json!({
        "id":"fixture", "input":"tape", "json_report":"json", "human_report":"human",
        "sha256":{"input":hex(b""), "json_report":hex(json.as_bytes()), "human_report":hex(human.as_bytes())}
    });
    let oracle = Oracle {
        members: seal::files(&root)?,
        root,
    };
    // This stand-in only plays back saved answers, regardless of input.
    let cli = out.join("cli");
    let run = |i, case: &V, tail: &str| {
        fs::write(
            &cli,
            format!(
                r#"#!/bin/sh
set -e
test "$1" = paxos-account
case "$#:$3" in
  3:--json) /bin/cat "$2.json" ;;
  2:) /bin/cat "$2.human"; {tail} ;;
  *) exit 1 ;;
esac
"#
            ),
        )?;
        fs::set_permissions(&cli, fs::Permissions::from_mode(0o700))?;
        oracle.compare(&cli, &out, "cases", i, case)
    };
    let result = run(0, &case, ":")?;
    assert_eq!(result["reports"]["json_report"]["argv"][3], "--json");
    assert_eq!(fs::read(out.join("cases/000/human.txt"))?, human.as_bytes());
    for (i, tail) in ["exit 7", "echo noise >&2", "echo"].into_iter().enumerate() {
        assert!(run(i + 1, &case, tail).is_err());
    }
    fs::write(oracle.root.join("tape"), b"other")?;
    case["sha256"]["input"] = json!(hex(b"other"));
    let err = run(4, &case, ":").unwrap_err().to_string();
    assert!(
        err.contains("CLI differs from linked account: fixture json_report"),
        "{err}"
    );
    fs::write(oracle.root.join("tape"), b"")?;
    case["sha256"]["input"] = json!(hex(b""));
    let wrong = human + "\n";
    fs::write(oracle.root.join("human"), &wrong)?;
    case["sha256"]["human_report"] = json!(hex(wrong.as_bytes()));
    let err = run(5, &case, ":").unwrap_err().to_string();
    assert!(
        err.contains("complete legacy report changed: fixture human_report"),
        "{err}"
    );
    fs::remove_dir_all(out)?;
    Ok(())
}
