use super::*;
fn temp(label: &str) -> PathBuf {
    let p = env::temp_dir().join(format!("custody-{}-{label}", std::process::id()));
    fs::create_dir(&p).unwrap();
    fs::canonicalize(p).unwrap()
}
fn gate(label: &str) -> Gate {
    let d = temp(label);
    Gate {
        root: d.clone(),
        inputs: d.clone(),
        bundles: BTreeMap::new(),
        work: d.clone(),
        out: d.clone(),
        invocation: Run::NoProbes,
        identity: json!({"subject":"test"}),
        tree: "tree".into(),
        revision: BASE.into(),
        q: d.join("none"),
        todo: BTreeMap::new(),
    }
}
#[test]
fn duplicate_even_if_count_unchanged() -> R<()> {
    assert!(inventory::rows("{\"id\":\"R.0\"}\n{\"id\":\"R.0\"}\n").is_err());
    let a = inventory::rows("{\"id\":\"R.0\"}\n{\"id\":\"R.2\"}\n")?;
    let b = inventory::rows("{\"id\":\"R.0\"}\n{\"id\":\"R.1\"}\n")?;
    assert!(inventory::reconcile(&a, &b).is_err());
    Ok(())
}
#[test]
fn no_a_row_or_whitespace_rewrite() -> R<()> {
    let b = inventory::rows("{\"id\":\"R.0\",\"revision\":\"B\"}\n")?;
    for s in [
        "{\"id\":\"R.0\",\"revision\":\"A\"}\n",
        "{\"id\":\"R.0\", \"revision\":\"B\"}\n",
    ] {
        assert!(inventory::reconcile(&inventory::rows(s)?, &b).is_err());
    }
    Ok(())
}
#[test]
fn missing_discriminator_wrong_source_and_repeated_witness() -> R<()> {
    let mut g = gate("layers");
    g.expect("history/P.queue".into(), "F".into())?;
    g.expect("test/K".into(), "literal-or-regression".into())?;
    for s in ["literal-or-regression", "C"] {
        assert!(g.finish("history/P.queue", s, V::Null).is_err());
    }
    g.finish("history/P.queue", "F", V::Null)?;
    assert!(g.finish("history/P.queue", "F", V::Null).is_err());
    assert!(g.complete().is_err());
    Ok(())
}
#[test]
fn moved_cut_and_wrong_producer_are_not_identity_changes() -> R<()> {
    let tape = |v: u64, n: u64| {
        format!(
            "{{\"implementation\":{v}}}\n{{\"what\":\"arm_crash\",\"completed_results\":{n}}}\n"
        )
        .into_bytes()
    };
    let a = json!(1);
    let b = json!(2);
    native::same_body(&tape(1, 2), &tape(2, 2), &a, &b)?;
    assert!(native::same_body(&tape(1, 2), &tape(2, 3), &a, &b).is_err());
    assert!(native::same_body(&tape(2, 2), &tape(2, 2), &a, &b).is_err());
    Ok(())
}
#[test]
fn no_changed_citations_or_wrong_digest() -> R<()> {
    let old = json!({"source_sha256":"a","line":43,"why":["a","b"]});
    let mut new = json!({"source_sha256":"b","line":43,"why":["a","b"]});
    native::compare_report(old.clone(), &new, "a", "b", None)?;
    assert!(native::compare_report(old.clone(), &new, "b", "b", None).is_err());
    new["why"] = json!(["b", "a"]);
    assert!(native::compare_report(old, &new, "a", "b", None).is_err());
    Ok(())
}
#[test]
fn account_fault_cannot_buy_diagnostic_miss() -> R<()> {
    let r = json!({"verdict":"diagnostic","trace":{"fault":null},"premises":{"status":"established"},"setup":{"status":"established"},"diagnostic":{"result":"miss"}});
    assert_eq!(
        native::diagnostic(&r, &json!({"facts":{"fault":null}}))?,
        "miss"
    );
    assert!(native::diagnostic(&r, &json!({"facts":{"fault":13}})).is_err());
    Ok(())
}
#[test]
fn unsupported_header_is_not_a_second_owner_kill() -> R<()> {
    let reject = || Err("not the declared timed Paxos configuration".to_string());
    controls::unsupported(reject(), reject())?;
    assert!(controls::unsupported(Ok(json!({"verdict":"outcome_miss"})), reject()).is_err());
    let mut g = gate("seed");
    g.expect("control/seed".into(), "ch/unsupported".into())?;
    assert!(
        g.finish("control/seed", "ch/progress", json!("outcome_miss"))
            .is_err()
    );
    Ok(())
}
#[test]
fn swapped_receipt_omission_extra_and_symlink() -> R<()> {
    let p = temp("closed");
    let f = p.join("receipt.json");
    fs::write(&f, b"one")?;
    seal::seal(&p)?;
    let pin = file_hash(&p.join("SHA256SUMS"))?;
    seal::closed(&p, &pin)?;
    assert!(seal::closed(&p, &hex(b"other")).is_err());
    fs::rename(&f, p.join("saved"))?;
    assert!(seal::closed(&p, &pin).is_err());
    fs::write(&f, b"two")?;
    assert!(seal::verify(&p, &fs::read_to_string(p.join("SHA256SUMS"))?).is_err());
    fs::write(&f, b"one")?;
    assert!(seal::closed(&p, &pin).is_err());
    std::os::unix::fs::symlink(&f, p.join("escape"))?;
    assert!(seal::files(&p).is_err());
    for s in ["../escape", "a/../b", "/outside", "./a", "x//b"] {
        assert!(seal::relative(s).is_err());
    }
    Ok(())
}
#[test]
fn alternate_dependency_even_with_a_lock_is_rejected() -> R<()> {
    let p = temp("dep");
    let q = temp("subject");
    for d in [&p, &q] {
        fs::write(d.join("Cargo.toml"), b"")?;
    }
    let meta = json!({"packages":[{"name":"recorded-time-probe","manifest_path":p.join("Cargo.toml"),"source":null},
        {"name":"quorum","manifest_path":q.join("Cargo.toml"),"source":null}]});
    probes::dependency(&meta, &p, &q)?;
    assert!(probes::dependency(&meta, &p, &p).is_err());
    Ok(())
}
#[test]
fn sealed_but_wrong_probe_lock_is_rejected() -> R<()> {
    let g = gate("wrong-lock");
    let p = &g.out;
    fs::create_dir(p.join("src"))?;
    for name in ["prediction.md", "falsifier.md", "src/main.rs"] {
        fs::write(p.join(name), b"fixture")?;
    }
    fs::write(p.join("Cargo.toml"), probes::template("Cargo.toml"))?;
    fs::write(p.join("Cargo.lock"), b"not the subject lock")?;
    fs::write(p.join("plan.json"), b"{}")?;
    seal::seal(p)?;
    let pin = file_hash(&p.join("SHA256SUMS"))?;
    assert_eq!(
        probes::plan(&g, "bench", p, &pin).unwrap_err().to_string(),
        "unexpected probe Cargo.lock"
    );
    Ok(())
}

#[test]
fn empty_queue_does_not_hide_a_missing_or_duplicated_receipt() -> R<()> {
    let mut g = gate("receipts");
    for id in ["history/a", "history/b"] {
        g.expect(id.into(), "R".into())?;
    }
    save(&g.out.join("inventory.json"), &json!(g.todo))?;
    for id in ["history/a", "history/b"] {
        g.finish(id, "R", json!("ok"))?;
    }
    g.complete()?;
    let p = g.out.join("results.jsonl");
    let text = fs::read_to_string(&p)?;
    fs::write(p, text.replace("history/b", "history/a"))?;
    assert!(g.complete().is_err());
    Ok(())
}

#[test]
fn driver_pin_covers_code_and_claims() -> R<()> {
    let k = "tools/recorded-time-custody/controls.tsv";
    let mut files = BTreeMap::from([(k.to_string(), hex(b"accepted"))]);
    let delta = b"deletion";
    let pin = hex(format!("# {BASE} {}\n{}  {k}\n", hex(delta), files[k]).as_bytes());
    driver_hash(&files, delta, &pin)?;
    assert!(driver_hash(&files, b"restored", &pin).is_err());
    let mut extra = files.clone();
    extra.insert("docs/tape.md".into(), hex(b"unreviewed"));
    assert!(driver_hash(&extra, delta, &pin).is_err());
    files.insert(k.to_owned(), hex(b"substitution"));
    assert!(driver_hash(&files, delta, &pin).is_err());
    Ok(())
}
#[test]
fn header_change_and_wrong_replayer_fail() {
    let id = json!("A");
    assert!(
        native::same_body(
            b"{\"implementation\":\"A\",\"seed\":7}\n",
            b"{\"implementation\":\"A\",\"seed\":8}\n",
            &id,
            &id
        )
        .is_err()
    );
    let r = json!({"source_sha256":"x","replay_implementation":"A"});
    assert!(native::compare_report(r.clone(), &r, "x", "x", Some((&id, &json!("B")))).is_err());
}
#[test]
fn passing_name_is_not_a_failed_ignored_or_duplicated_test() -> R<()> {
    let name = "test witness ... ok\n";
    assert_eq!(inventory::test_names(name)?.len(), 1);
    for other in [
        "test witness ... FAILED\n",
        "test witness ... ignored\n",
        name,
    ] {
        assert!(inventory::test_names(&format!("{name}{other}")).is_err());
    }
    Ok(())
}
#[test]
fn unsupported_legacy_shape_is_not_normalized() {
    for v in [json!("é"), json!({"nested":1})] {
        let r = json!({"replay_implementation":1,"status":v});
        assert!(history::diagnostic(r.to_string().as_bytes(), &json!(1)).is_err());
    }
}
#[test]
fn archive_aliases_links_and_symlinked_parents_are_rejected() -> R<()> {
    for list in ["./a\na\n", "a\n../a\n", "/outside\n", "a/../b\n"] {
        assert!(seal::archive_names(list).is_err());
    }
    let dir = temp("links");
    fs::create_dir(dir.join("real"))?;
    fs::write(dir.join("real/a"), "data")?;
    std::os::unix::fs::symlink("real", dir.join("link"))?;
    assert!(seal::verify(&dir, &format!("{}  link/a\n", hex(b"data"))).is_err());
    output(
        Command::new("tar")
            .current_dir(&dir)
            .args(["cf", "link.tar", "link"]),
    )?;
    assert!(seal::extract(&dir.join("link.tar"), &dir.join("out")).is_err());
    Ok(())
}
#[test]
fn good_probe_header_is_not_a_valid_tape() -> R<()> {
    let b = native::capture("P.queue")?;
    let id = json!(tape::Implementation::current());
    let observation = probes::observation(&b, &id)?;
    assert_eq!(observation["replay"]["uncertified_answers"], 0);
    let mut header = b[..=b.iter().position(|x| *x == b'\n').unwrap()].to_vec();
    assert!(probes::observation(&header, &id).is_err());
    header.extend(b"{}\n");
    assert!(probes::observation(&header, &id).is_err());
    Ok(())
}

#[test]
fn committed_reproduction_requires_an_explicit_choice() -> R<()> {
    let flag = String::from("--no-probes");
    let mut g = gate("no-probes");
    g.invocation = Run::parse("final", std::slice::from_ref(&flag))?;
    assert_eq!(g.invocation, Run::NoProbes);
    assert_eq!(g.invocation.probes(), "none");
    inventory::probe_obligations(&mut g)?;
    assert!(g.todo.is_empty());
    assert!(Run::parse("review", &[]).is_err());
    assert!(Run::parse("review", std::slice::from_ref(&flag)).is_err());
    assert!(Run::parse("final", &[flag.clone(), LOCK.into()]).is_err());
    let mut seat = [String::from("bench"), String::from("/plan"), LOCK.into()];
    assert_eq!(Run::parse("seat", &seat)?, Run::Seat);
    for i in 0..3 {
        let saved = std::mem::replace(&mut seat[i], flag.clone());
        assert!(Run::parse("seat", &seat).is_err());
        seat[i] = saved;
    }
    let mut args = vec![String::from("/experiments")];
    for _ in 0..4 {
        args.push(LOCK.into());
    }
    for n in 0..args.len() {
        assert!(Run::parse("final", &args[..n]).is_err());
    }
    for i in 0..args.len() {
        let mut mixed = args.clone();
        mixed[i] = flag.clone();
        assert!(Run::parse("final", &mixed).is_err());
    }
    g.invocation = Run::parse("final", &args)?;
    assert_eq!(g.invocation.probes(), "bench+audit");
    inventory::probe_obligations(&mut g)?;
    assert_eq!(
        g.todo.keys().map(String::as_str).collect::<Vec<_>>(),
        ["probe/audit", "probe/bench"]
    );
    Ok(())
}
