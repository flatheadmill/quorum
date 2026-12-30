//! Even with Zero's file. Lose either the proposal on its way to One
//! or the vote on its way back. Only the second past loses a disk.
#[path = "support/live.rs"]
pub mod live;
#[path = "unheard/read.rs"]
mod read;
#[path = "support/road.rs"]
pub mod road;

use live::{Live, ONE, ZERO, endpoints};
use quorum::NodeId;
use road::{ADA, Road, TWO, Until, open};
use serde_json::json;
use std::{fs, path::Path};

enum Past<'a> {
    Miss,
    Won(&'a Path), // Where to keep the displaced original.
}

type Files = [Vec<u8>; 4];

fn files(dir: &Path) -> Files {
    ["0", "1", "2", "3"].map(|name| fs::read(dir.join(name)).unwrap())
}

struct Run {
    original: Files,
    restart: Files,
    finish: Files,
}

fn second(road: &mut Road, ada: &mut Live, past: &Past) {
    let order = json!({"name":{"customer":"Ada","order":2},"work":"rush"});
    let mut sent = road.submit(ada, json!({"offer":order,"at":ZERO}));
    let i = sent.iter().position(|f| f.to == ONE).unwrap();
    let proposal = sent.remove(i);
    assert_eq!(proposal.message["type"], "accept");
    if matches!(past, Past::Won(_)) {
        let [lost] = road
            .deliver(ZERO, proposal)
            .try_into()
            .expect("one reply from One");
        assert_eq!(lost.id.node, ONE);
        assert_eq!(lost.to, ZERO);
        assert_eq!(lost.message["type"], "accepted");
    }

    // Two is down. Zero hears only its own vote. There is no ticket
    // for the courier to keep this time.
    assert!(road.drain(ZERO, sent, Until::Empty).is_empty());
}

fn play(dir: &Path, past: Past, back: NodeId) -> Run {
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
    let backup = fs::read(&file).unwrap();
    road.stop_desk(TWO);
    second(&mut road, &mut ada, &past);
    road.stop();
    let original = files(dir);
    match past {
        Past::Miss => assert!(original[1] == backup),
        Past::Won(displaced) => {
            assert!(original[1].starts_with(&backup) && original[1] != backup);
            fs::rename(&file, displaced).unwrap();
            fs::write(&file, backup).unwrap();
        }
    }

    // Only now choose who returns with Two.
    let restart = files(dir);
    let (partner, closed, number) = match back {
        ONE => (&one, 0, 2),
        ZERO => (&zero, 1, 3),
        _ => unreachable!(),
    };
    let mut road = Road::start((back, partner), (TWO, &two));
    road.wake(TWO);
    let order = json!({"name":{"customer":"Ada","order":3},"work":"regular"});
    let third = road.ask(&mut ada, json!({"offer":order,"at":TWO}));
    open(&mut ada, third, TWO, 9, number);
    road.stop();
    ada.stop();

    let finish = files(dir);
    assert!(finish[closed] == restart[closed]);
    for (now, then) in finish.iter().zip(&restart) {
        assert!(now.starts_with(then));
    }
    Run {
        original,
        restart,
        finish,
    }
}

fn pair(root: &Path, name: &str, back: NodeId) -> [Files; 2] {
    let dir = root.join(name);
    fs::create_dir(&dir).unwrap();
    let displaced = root.join("displaced").join(name);
    let miss = play(&dir.join("miss"), Past::Miss, back);
    let won = play(&dir.join("won"), Past::Won(&displaced), back);
    assert!(
        miss.restart == won.restart,
        "{name}: different files at restart"
    );
    assert!(
        miss.finish == won.finish,
        "{name}: different finished files"
    );
    [miss.original, won.original]
}

#[test]
fn even_with_zeros_file() {
    let root = live::directory("unheard");
    println!("Journals: {}", root.display());
    fs::create_dir(root.join("displaced")).unwrap();
    let one = pair(&root, "one", ONE);
    let zero = pair(&root, "zero", ZERO);
    assert!(one == zero, "different pasts before replacing One's disk");
    read::compare(&root);
    if std::env::var_os("KEEP_UNHEARD").is_none() {
        fs::remove_dir_all(root).unwrap();
    }
}
