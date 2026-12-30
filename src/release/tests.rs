use super::*;
use crate::{
    Context,
    time::{Event::*, Input, LocalTime},
};
use serde_json::json;
use std::fs;

mod live;

fn input(id: u64, at: u64, event: time::Event) -> Input {
    Input {
        input_id: InputId(id),
        to: NodeId(0),
        observed_at: LocalTime(at),
        event,
    }
}

fn zero() -> NodeSpec {
    scenarios::header("one-order-raft-delivered")
        .unwrap()
        .nodes
        .into_iter()
        .find(|n| n.node == NodeId(0))
        .unwrap()
}

fn play(path: &Path, inputs: &[Input]) -> Result<Vec<Frame>> {
    let mut bytes = Vec::new();
    run(path, "poll", &zero(), inputs, &mut bytes, |_, _| Ok(()))?;
    Ok(serde_json::Deserializer::from_slice(&bytes)
        .into_iter::<Frame>()
        .map(|f| f.unwrap())
        .collect())
}

fn grant(round: &Value) -> Input {
    input(
        7,
        18,
        Message {
            from: NodeId(1),
            payload: json!({"type":"pre_vote_response","voter":1,"term":0,
                           "round":round,"granted":true}),
        },
    )
}

fn grant_frame() -> Frame {
    let round = json!({"candidate":0,"last":{"index":-1,"term":0},"prospective":1,"token":4});
    let Message { from, payload } = grant(&round).event else {
        unreachable!()
    };
    Frame {
        id: EffectId {
            run: "poll".into(),
            node: from,
            incarnation: Incarnation(3),
            input_id: InputId(51),
            index: 2,
        },
        to: NodeId(0),
        message: payload,
    }
}

fn receive(id: u64, frame: Frame) -> Turn {
    Turn::Received {
        input_id: InputId(id),
        observed_at: LocalTime(18),
        peer: NodeId(1),
        frame,
    }
}

#[test]
fn the_envelope_stays_outside_the_answer() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("quorum-envelope-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let script = dir.join("script");
    let path = dir.join("frame");
    let spec = zero();
    create(&script, "poll", &spec)?;
    create(&path, "poll", &spec)?;
    let start = input(0, 0, Start);
    let wake = input(4, 16, Wake);
    let frame = grant_frame();
    let call = grant(&frame.message["round"]);
    let mut expected = vec![];
    run(
        &script,
        "poll",
        &spec,
        &[start.clone(), wake.clone(), call.clone()],
        &mut expected,
        |_, _| Ok(()),
    )?;
    let turns = [
        Turn::Scripted(start),
        Turn::Scripted(wake),
        receive(7, frame.clone()),
    ];
    let mut sent = vec![];
    run_turns(&path, "poll", &spec, &turns, &mut sent, |_, _| Ok(()))?;
    assert_eq!(sent, expected);

    let bytes = fs::read(&path).unwrap();
    let mut rows = tape::decode(&bytes)?;
    assert_eq!(rows[0].fields["schema"], "endpoint/2");
    let i = rows
        .iter()
        .position(|r| r.what == "dispatch" && r.why == "message")
        .unwrap();
    let receipt = &rows[i];
    assert_eq!(receipt.timed_input()?, call);
    assert_eq!(receipt.fields["source"], "frame");
    assert_eq!(receipt.get::<EffectId>("origin")?, frame.id);
    assert_eq!(check(&bytes)?.high_water, Some(InputId(7)));

    // Zero alone cannot tell whether One used a different input.
    let mut other = rows.clone();
    other[i].fields["origin"]["input_id"] = json!(52);
    check(&tape::encode(&other))?;

    // Change only the testimony. Every other byte, including the
    // outgoing requests and their identities, is unchanged.
    rows[i].fields.remove("origin");
    assert!(check(&tape::encode(&rows)).is_err());
    rows[i].fields.insert("source".into(), json!("scripted"));
    assert_eq!(tape::encode(&rows), fs::read(&script).unwrap());
    rows[i].fields.remove("source");
    assert!(check(&tape::encode(&rows)).is_err());
    fs::remove_dir_all(dir).unwrap();
    Ok(())
}

#[test]
fn check_the_whole_route_before_starting() -> Result<()> {
    let path = std::env::temp_dir().join(format!("quorum-route-{}", std::process::id()));
    let spec = zero();
    create(&path, "poll", &spec)?;
    let before = fs::read(&path).unwrap();
    let mut wrong_run = grant_frame();
    wrong_run.id.run = "elsewhere".into();
    let mut wrong_peer = grant_frame();
    wrong_peer.id.node = NodeId(2);
    let mut wrong_desk = grant_frame();
    wrong_desk.to = NodeId(1);
    for bad in [
        receive(7, wrong_run),
        receive(7, wrong_peer),
        receive(7, wrong_desk),
        receive(4, grant_frame()),
    ] {
        let turns = [
            Turn::Scripted(input(0, 0, Start)),
            Turn::Scripted(input(4, 16, Wake)),
            bad,
        ];
        let mut sent = vec![];
        let result = run_turns(&path, "poll", &spec, &turns, &mut sent, |_, _| {
            panic!("reached the barrier")
        });
        assert!(result.is_err());
        assert!(sent.is_empty());
        assert_eq!(fs::read(&path).unwrap(), before);
    }
    fs::remove_file(path).unwrap();
    Ok(())
}

#[test]
fn even_an_unfinished_receipt_needs_its_origin() -> Result<()> {
    let path = std::env::temp_dir().join(format!("quorum-receipt-{}", std::process::id()));
    let spec = zero();
    create(&path, "poll", &spec)?;
    let frame = grant_frame();
    let turns = [
        Turn::Scripted(input(0, 0, Start)),
        receive(7, frame.clone()),
    ];
    run_turns(&path, "poll", &spec, &turns, io::sink(), |_, _| Ok(()))?;
    let mut rows = tape::decode(&fs::read(&path).unwrap())?;
    let i = rows
        .iter()
        .position(|r| r.what == "dispatch" && r.why == "message")
        .unwrap();
    rows.truncate(i + 1);
    let cut = tape::encode(&rows);
    assert_eq!(check(&cut)?.uncertified_answers, 1);
    let refuse = |lie: &[Event]| {
        let edited = tape::encode(lie);
        let why = check(&edited).unwrap_err();
        fs::write(&path, &edited).unwrap();
        assert_eq!(play(&path, &[input(8, 0, Start)]).unwrap_err(), why);
        assert_eq!(fs::read(&path).unwrap(), edited);
    };
    for field in ["source", "origin"] {
        let mut lie = rows.clone();
        lie[i].fields.remove(field);
        refuse(&lie);
    }
    for (field, value) in [
        ("source", json!("unknown")),
        ("source", json!("scripted")),
        ("origin", Value::Null),
        ("from", json!(2)),
        ("to", json!(1)),
    ] {
        let mut lie = rows.clone();
        lie[i].fields.insert(field.into(), value);
        refuse(&lie);
    }
    let mut lie = rows.clone();
    lie[i].fields["origin"]["run"] = json!("elsewhere");
    refuse(&lie);
    let mut lie = rows.clone();
    lie[i].fields["origin"]["extra"] = json!(0);
    refuse(&lie);
    let mut lie = rows.clone();
    lie[1].fields.insert("origin".into(), json!(frame.id));
    refuse(&lie);

    // No re-execution of the interrupted turn. A fresh dispatch of
    // the same frame has its own local number and keeps the old name.
    fs::write(&path, &cut).unwrap();
    let turns = [
        Turn::Scripted(input(8, 0, Start)),
        receive(9, frame.clone()),
    ];
    run_turns(&path, "poll", &spec, &turns, io::sink(), |_, _| Ok(()))?;
    let bytes = fs::read(&path).unwrap();
    assert!(bytes.starts_with(&cut));
    let report = check(&bytes)?;
    assert_eq!(report.uncertified_answers, 1);
    assert_eq!(report.incarnation, Some(Incarnation(1)));
    assert_eq!(report.high_water, Some(InputId(9)));
    let rows = tape::decode(&bytes)?;
    let copies: Vec<_> = rows
        .iter()
        .filter(|r| r.fields.contains_key("origin"))
        .collect();
    assert_eq!(copies.len(), 2);
    assert_eq!(copies[1].get::<EffectId>("origin")?, frame.id);
    fs::remove_file(path).unwrap();
    Ok(())
}

// A new envelope identity on the outside wouldn't change the token
// Raft actually sees on the inside.
#[test]
fn a_grant_for_the_previous_life() -> Result<()> {
    let path = std::env::temp_dir().join(format!("quorum-poll-{}", std::process::id()));
    let spec = zero();
    create(&path, "poll", &spec)?;
    let opening = [input(0, 0, Start), input(4, 16, Wake)];
    let first = play(&path, &opening)?;
    assert_eq!(first.len(), 2);
    let round = &first[0].message["round"];
    assert_eq!(round["token"], 4);
    let old_grant = grant(round);

    // Bypass the driver: the old grant counts if we reuse Wake 4.
    let mut replacement = scenarios::timed_factory(&spec, &[])?;
    let mut out = vec![];
    for call in opening.iter().chain([&old_grant]) {
        out.clear();
        replacement.receive(&mut Context::new(spec.node, &mut out), call);
    }
    assert!(out.iter().any(|d| matches!(d, Desire::Send { message, .. }
                                            if message["type"] == "request_vote")));

    let before = fs::read(&path).unwrap();
    assert!(play(&path, &[input(4, 0, Start)]).is_err());
    assert_eq!(fs::read(&path).unwrap(), before);
    let second = play(&path, &[input(5, 0, Start), input(6, 16, Wake), old_grant])?;
    assert_eq!(second.len(), 2);
    assert!(
        second
            .iter()
            .all(|f| f.id.incarnation == Incarnation(1) && f.message["round"]["token"] == 6)
    );
    let bytes = fs::read(&path).unwrap();
    let report = check(&bytes)?;
    assert_eq!(report.completed_answers, 5);
    assert!(report.saves.is_empty());
    let last = tape::decode(&bytes)?.pop().unwrap();
    assert_eq!(last.what, "close");
    assert_eq!(last.fields["input_id"], 7);
    assert_eq!(last.fields["count"], 0);
    fs::remove_file(path).unwrap();
    Ok(())
}

#[test]
fn the_unclosed_call_spent_its_id() -> Result<()> {
    let path = std::env::temp_dir().join(format!("quorum-open-{}", std::process::id()));
    create(&path, "poll", &zero())?;
    play(&path, &[input(0, 0, Start), input(u64::MAX - 1, 16, Wake)])?;
    let rows = tape::decode(&fs::read(&path).unwrap())?;
    let cut = rows
        .iter()
        .position(|r| r.what == "dispatch" && r.why == "wake")
        .unwrap();
    fs::write(&path, tape::encode(&rows[..=cut])).unwrap();
    assert!(play(&path, &[input(u64::MAX - 1, 0, Start)]).is_err());
    assert!(play(&path, &[input(u64::MAX, 0, Start)])?.is_empty());
    let bytes = fs::read(&path).unwrap();
    let report = check(&bytes)?;
    assert_eq!(report.completed_answers, 2);
    assert_eq!(report.uncertified_answers, 1);
    assert_eq!(report.high_water, Some(InputId(u64::MAX)));
    assert!(play(&path, &[input(0, 0, Start)]).is_err());
    assert_eq!(fs::read(&path).unwrap(), bytes);
    fs::remove_file(path).unwrap();
    Ok(())
}

#[test]
fn the_answer_and_the_drain_can_lie_independently() -> Result<()> {
    let path = std::env::temp_dir().join(format!("quorum-drain-{}", std::process::id()));
    create(&path, "poll", &zero())?;
    let round = json!({"candidate":0,"last":{"index":-1,"term":0},"prospective":1,"token":4});
    play(
        &path,
        &[input(0, 0, Start), input(4, 16, Wake), grant(&round)],
    )?;
    let bytes = fs::read(&path).unwrap();
    let rows = tape::decode(&bytes)?;
    // The grant led to two Saves (term, vote), then two RequestVotes.
    let data: Vec<_> = rows
        .iter()
        .enumerate()
        .filter_map(|(i, r)| (r.what == "attempt" && r.why == "save").then_some(i))
        .collect();
    let [term, vote] = data[..] else {
        panic!("expected two records")
    };
    let send = vote + 2;
    assert_eq!(rows[send].why, "send");

    for n in 1..=rows.len() {
        let report = check(&tape::encode(&rows[..n]))?;
        if n == vote + 1 {
            assert_eq!(report.completed_answers, 3);
            assert_eq!(report.saves.len(), 2);
            assert_eq!(report.open_attempts[0].index, 1);
        }
    }
    assert!(check(&bytes[..bytes.len() - 1]).is_err());

    // Move the Send with its result ahead of the vote, leaving the
    // entire answer intact. Inert replay can't spot it.
    let mut lie = rows.clone();
    lie[vote..send + 2].rotate_right(2);
    for (i, r) in lie.iter_mut().enumerate() {
        r.seq = i as u64;
    }
    read::replay(&lie, &zero())?;
    assert!(read::drain(&lie).is_err());

    let mut lie = rows.clone();
    lie[vote].fields["record"] = rows[term].fields["record"].clone();
    assert!(read::drain(&lie).is_err());

    // Change the destination consistently across the answer and drain.
    // Only reexecution of receive can tell us what it should have been.
    let mut lie = rows.clone();
    for r in &mut lie {
        if r.why == "send" && r.fields["desire_id"] == rows[send].fields["desire_id"] {
            r.fields["to"] = json!(3);
        }
    }
    read::drain(&lie)?;
    let why = read::replay(&lie, &zero()).unwrap_err();
    // Reopening must catch the same lie before appending a new Start.
    let edited = tape::encode(&lie);
    fs::write(&path, &edited).unwrap();
    assert_eq!(play(&path, &[input(8, 0, Start)]).unwrap_err(), why);
    assert_eq!(fs::read(&path).unwrap(), edited);
    fs::remove_file(path).unwrap();
    Ok(())
}
