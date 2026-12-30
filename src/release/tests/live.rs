use super::*;
use Service::{Prompt, Received, Stop, Time};

fn desk(name: &str) -> Result<std::path::PathBuf> {
    let path = std::env::temp_dir().join(format!("quorum-{name}-{}", std::process::id()));
    create(&path, "poll", &zero())?;
    Ok(path)
}

fn contact(at: u64) -> Service {
    let mut frame = grant_frame();
    frame.id.input_id = InputId(50);
    frame.message = json!({
        "type":"append_entries","term":1,"leader":1,
        "prev":{"index":-1,"term":0},"entries":[],"leader_commit":-1
    });
    Received {
        observed_at: LocalTime(at),
        peer: NodeId(1),
        frame,
    }
}

fn serve(path: &Path, next: impl FnMut(Option<LocalTime>) -> Result<Service>) -> Result<Vec<u8>> {
    let mut wire = vec![];
    run_live(
        path,
        "poll",
        &zero(),
        LocalTime(0),
        next,
        &mut wire,
        |_, _| Ok(()),
    )?;
    Ok(wire)
}

#[test]
fn a_local_prompt_has_a_clock_and_no_envelope() -> Result<()> {
    let path = std::env::temp_dir().join(format!("quorum-prompt-{}", std::process::id()));
    let spec = &scenarios::header("wake-custody")?.nodes[0];
    create(&path, "local", spec)?;
    let replace = |at| Prompt {
        observed_at: LocalTime(at),
        value: json!("replace"),
    };
    let mut steps = [(4, Time(LocalTime(2))), (4, replace(3)), (8, replace(2))].into_iter();
    let error = run_live(
        &path,
        "local",
        spec,
        LocalTime(0),
        |due| {
            let (deadline, action) = steps.next().unwrap();
            assert_eq!(due, Some(LocalTime(deadline)));
            Ok(action)
        },
        io::sink(),
        |_, _| Ok(()),
    )
    .unwrap_err();
    assert!(error.contains("clock went backwards"));
    let bytes = fs::read(&path).unwrap();
    assert_eq!(check(&bytes)?.high_water, Some(InputId(1)));
    let mut rows = tape::decode(&bytes)?;
    let i = rows.iter().position(|r| r.why == "client").unwrap();
    assert_eq!(
        rows[i].timed_input()?,
        input(1, 3, Client(json!("replace")))
    );
    for field in ["origin", "source", "from"] {
        assert!(!rows[i].fields.contains_key(field));
    }
    // Even a torn-off answer cannot put a peer on a local prompt.
    rows[i]
        .fields
        .insert("origin".into(), json!(grant_frame().id));
    assert!(check(&tape::encode(&rows[..=i])).is_err());
    fs::remove_file(path).unwrap();
    Ok(())
}

// A deadline already due can be superseded before time service.
#[test]
fn the_due_wake_was_replaced() -> Result<()> {
    let path = desk("replaced")?;
    let mut step = 0;
    serve(&path, |deadline| {
        step += 1;
        let (due, action) = match step {
            1 => {
                let other = File::options().read(true).append(true).open(&path).unwrap();
                assert!(matches!(
                    other.try_lock(),
                    Err(fs::TryLockError::WouldBlock)
                ));
                (Some(16), Time(LocalTime(15)))
            }
            2 => (Some(16), contact(16)),
            3 => (Some(32), Time(LocalTime(16))),
            4 => (
                Some(32),
                Received {
                    observed_at: LocalTime(22),
                    peer: NodeId(1),
                    frame: grant_frame(),
                },
            ),
            5 => (Some(32), Time(LocalTime(32))),
            // The next Wake is so late that a new deadline would
            // overflow. Raft returns no Schedule. Don't fire twice.
            6 => (Some(48), Time(LocalTime(u64::MAX))),
            7 => (None, Time(LocalTime(u64::MAX))),
            8 => (None, Stop),
            _ => unreachable!(),
        };
        assert_eq!(deadline, due.map(LocalTime));
        Ok(action)
    })?;
    assert_eq!(step, 8);
    let rows = tape::decode(&fs::read(&path).unwrap())?;
    assert_eq!(rows[1].fields["live"], true);
    let calls: Vec<_> = rows
        .iter()
        .filter(|r| r.what == "dispatch")
        .map(|r| {
            (
                r.why.as_str(),
                r.fields["input_id"].as_u64().unwrap(),
                r.when,
            )
        })
        .collect();
    assert_eq!(
        calls,
        [
            ("start", 0, 0),
            ("message", 1, 16),
            ("message", 2, 22),
            ("wake", 3, 32),
            ("wake", 4, u64::MAX),
        ]
    );
    for n in 1..=rows.len() {
        check(&tape::encode(&rows[..n]))?;
    }
    // Stop on a dispatch, before anything about its answer is known.
    let i = rows.iter().position(|r| r.why == "wake").unwrap();
    let mut early = rows[..=i].to_vec();
    early[i].when = 31;
    early[i].fields.insert("observed_at".into(), json!(31));
    assert!(
        read::drain(&early)
            .unwrap_err()
            .contains("no registration due")
    );

    let mut scripted = rows.clone();
    let letter = scripted.iter_mut().find(|r| r.why == "message").unwrap();
    letter.fields.remove("origin");
    letter.fields.insert("source".into(), json!("scripted"));
    read::replay(&scripted, &zero())?;
    assert!(
        read::drain(&scripted)
            .unwrap_err()
            .contains("scripted input")
    );

    refuse_extra_wake(&path, rows, Incarnation(0), 5)?;
    fs::remove_file(path).unwrap();
    Ok(())
}

#[test]
fn a_new_life_does_not_inherit_an_unspent_timer() -> Result<()> {
    let path = desk("unspent")?;
    // The second Start cannot ask for a future deadline. There is
    // nothing to overwrite a stale registration if the reader kept it.
    for (at, expected) in [(100, Some(LocalTime(116))), (u64::MAX, None)] {
        run_live(
            &path,
            "poll",
            &zero(),
            LocalTime(at),
            |deadline| {
                assert_eq!(deadline, expected);
                Ok(Stop)
            },
            io::sink(),
            |_, _| Ok(()),
        )?;
    }
    let bytes = fs::read(&path).unwrap();
    assert_eq!(check(&bytes)?.completed_answers, 2);
    refuse_extra_wake(&path, tape::decode(&bytes)?, Incarnation(1), 2)?;
    fs::remove_file(path).unwrap();
    Ok(())
}

// A complete, correctly answered extra Wake. With no election
// pending, Raft returns nothing. Answer replay accepts the lie.
fn refuse_extra_wake(path: &Path, mut rows: Vec<Event>, life: Incarnation, id: u64) -> Result<()> {
    let fake = input(id, u64::MAX, Wake);
    for mut row in [
        rows::dispatch(&fake, life, None, true),
        rows::close(&fake, life, 0),
    ] {
        row.seq = rows.len() as u64;
        rows.push(row);
    }
    read::replay(&rows, &zero())?;
    let lie = tape::encode(&rows);
    let why = check(&lie).unwrap_err();
    assert!(why.contains("no registration due"));
    fs::write(path, &lie).unwrap();
    assert_eq!(play(path, &[input(id + 1, 0, Start)]).unwrap_err(), why);
    assert_eq!(fs::read(path).unwrap(), lie);
    Ok(())
}

#[test]
fn a_message_can_cancel_the_timer() -> Result<()> {
    let path = desk("cancel")?;
    let mut steps = [contact(u64::MAX), Time(LocalTime(u64::MAX)), Stop].into_iter();
    serve(&path, |deadline| {
        let event = steps.next().unwrap();
        assert_eq!(
            deadline,
            matches!(event, Received { .. }).then_some(LocalTime(16))
        );
        Ok(event)
    })?;
    let bytes = fs::read(&path).unwrap();
    assert_eq!(check(&bytes)?.high_water, Some(InputId(1)));
    let last = tape::decode(&bytes)?.pop().unwrap();
    assert_eq!(last.what, "result");
    assert_eq!(last.why, "schedule");
    assert!(last.fields["deadline"].is_null());
    fs::remove_file(path).unwrap();
    Ok(())
}

#[test]
fn early_time_service_spends_no_id_but_advances_the_clock() -> Result<()> {
    let path = desk("clock-check")?;
    let mut steps = [Time(LocalTime(15)), contact(14)].into_iter();
    let error = serve(&path, |_| Ok(steps.next().unwrap())).unwrap_err();
    assert!(error.contains("clock went backwards"));
    assert_eq!(
        check(&fs::read(&path).unwrap())?.high_water,
        Some(InputId(0))
    );

    // A batch may leave a gap. The live Start takes the very next
    // name. With none left for the due Wake, fail without wrapping.
    play(&path, &[input(u64::MAX - 1, 0, Start)])?;
    let mut steps = [Time(LocalTime(15)), Time(LocalTime(16))].into_iter();
    let error = serve(&path, |_| Ok(steps.next().unwrap())).unwrap_err();
    assert!(error.contains("no more inputs"));
    assert!(steps.next().is_none());
    let bytes = fs::read(&path).unwrap();
    assert_eq!(check(&bytes)?.high_water, Some(InputId(u64::MAX)));
    assert!(serve(&path, |_| unreachable!()).is_err());
    assert_eq!(fs::read(&path).unwrap(), bytes);
    fs::remove_file(path).unwrap();
    Ok(())
}

#[test]
fn a_failed_send_leaves_the_new_deadline_on_paper() -> Result<()> {
    let path = desk("unarmed")?;
    let mut calls = 0;
    let failed = run_live(
        &path,
        "poll",
        &zero(),
        LocalTime(100),
        |due| {
            calls += 1;
            assert_eq!(calls, 1);
            assert_eq!(due, Some(LocalTime(116)));
            Ok(Time(due.unwrap()))
        },
        io::sink(),
        |_, _| Err(io::Error::other("stop here")),
    );
    assert!(failed.unwrap_err().contains("stop here"));
    let prefix = fs::read(&path).unwrap();
    let report = check(&prefix)?;
    assert_eq!(report.high_water, Some(InputId(1)));
    assert_eq!(report.open_attempts.len(), 1);
    let rows = tape::decode(&prefix)?;
    let timers: Vec<_> = rows
        .iter()
        .filter(|r| r.why == "schedule")
        .map(|r| (r.what.as_str(), r.fields["deadline"].as_u64().unwrap()))
        .collect();
    assert_eq!(
        timers,
        [
            ("desire", 116),
            ("attempt", 116),
            ("result", 116),
            ("desire", 132)
        ]
    );

    // A replacement gets neither the first clock nor the unarmed
    // deadline. Its pre-vote token still has to be new.
    let mut steps = [(16, Time(LocalTime(16))), (32, Stop)].into_iter();
    let wire = serve(&path, |deadline| {
        let (due, action) = steps.next().unwrap();
        assert_eq!(deadline, Some(LocalTime(due)));
        Ok(action)
    })?;
    let first = serde_json::Deserializer::from_slice(&wire)
        .into_iter::<Frame>()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(first.id.incarnation, Incarnation(1));
    assert_eq!(first.id.input_id, InputId(3));
    assert_eq!(first.message["round"]["token"], 3);
    let bytes = fs::read(&path).unwrap();
    assert!(bytes.starts_with(&prefix));
    assert_eq!(check(&bytes)?.open_attempts, report.open_attempts);
    fs::remove_file(path).unwrap();
    Ok(())
}
