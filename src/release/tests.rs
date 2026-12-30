use super::*;
use crate::{
    Context,
    time::{Event::*, Input, LocalTime},
};
use serde_json::json;
use std::fs;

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
