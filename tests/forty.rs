//! Forty good lines. Only Won replaces a stopped voter's journal
//! with an older copy. No change of run, name or membership.
#[path = "support/live.rs"]
pub mod live;
#[path = "forty/read.rs"]
mod read;
#[path = "support/road.rs"]
pub mod road;

use live::{Live, ONE, ZERO, endpoints};
use road::{ADA, Letter, Road, TWO, Until, open};
use serde_json::json;
use std::{fs, path::Path};

enum Case {
    Miss,
    Won,
    Intact,
}

fn second(road: &mut Road, ada: &mut Live, case: &Case) -> Option<Letter> {
    let order = json!({"name":{"customer":"Ada","order":2},"work":"rush"});
    let mut sent = road.submit(ada, json!({"offer":order,"at":ZERO}));

    // Two is down: its copy is lost, not delayed. In Miss, lose
    // One's copy too. Zero still opens its own in all three runs.
    if matches!(case, Case::Miss) {
        let i = sent.iter().position(|f| f.to == ONE).unwrap();
        assert_eq!(sent.remove(i).message["type"], "accept");
        assert!(road.drain(ZERO, sent, Until::Reply).is_empty());
        return None;
    }

    // Keep the actual reply. Drop the Chosens behind it.
    let [reply] = road
        .drain(ZERO, sent, Until::Reply)
        .try_into()
        .expect("one reply");
    Some(reply)
}

fn play(dir: &Path, case: Case) {
    let [zero, one, two, customer] = endpoints(
        dir,
        "paxos",
        "one-order-paxos-delivered",
        [ZERO, ONE, TWO, ADA],
    );
    let mut ada = customer.start();
    let mut road = Road::start((ZERO, &zero), (ONE, &one));
    road.start_desk(TWO, &two);
    road.wake(ZERO);
    let order = json!({"name":{"customer":"Ada","order":1},"work":"regular"});
    let first = road.ask(&mut ada, order);
    open(&mut ada, first, ZERO, 7, 1);

    let file = dir.join("1");
    let backup = dir.join("backup");
    fs::copy(&file, &backup).unwrap();
    road.stop_desk(TWO);
    let held = second(&mut road, &mut ada, &case);
    road.stop();

    match case {
        Case::Miss => assert!(fs::read(&file).unwrap() == fs::read(&backup).unwrap()),
        Case::Won => {
            // The deliberate breach. Keep the displaced file for the reader.
            fs::rename(&file, dir.join("absent")).unwrap();
            fs::copy(&backup, &file).unwrap();
        }
        Case::Intact => {}
    }

    let mut road = Road::start((ONE, &one), (TWO, &two));
    road.wake(TWO);
    let order = json!({"name":{"customer":"Ada","order":3},"work":"regular"});
    let third = road.ask(&mut ada, json!({"offer":order,"at":TWO}));
    let number = if matches!(case, Case::Intact) { 3 } else { 2 };
    open(&mut ada, third, TWO, 9, number);
    road.stop();

    fs::copy(dir.join("3"), dir.join("before")).unwrap();
    if let Some(reply) = held {
        open(&mut ada, reply, ZERO, 8, 2);
    }
    ada.stop();
}

#[test]
fn forty_good_lines() {
    let root = live::directory("forty");
    println!("Journals: {}", root.display());
    play(&root.join("miss"), Case::Miss);
    play(&root.join("won"), Case::Won);
    play(&root.join("intact"), Case::Intact);
    read::compare(&root);
    if std::env::var_os("KEEP_FORTY").is_none() {
        fs::remove_dir_all(root).unwrap();
    }
}
