//! Which desk comes back?
//! Two identical pasts, down to the last byte. Only the choice of
//! which voter to reopen with Two changes below the crease.
#[path = "support/live.rs"]
pub mod live;
#[path = "mirror/read.rs"]
mod read;
#[path = "support/road.rs"]
pub mod road;

use live::{Endpoint, Live, ONE, ZERO, endpoints};
use quorum::NodeId;
use road::{ADA, Road, TWO};
use serde_json::json;
use std::{fs, path::Path};

struct Past {
    zero: Endpoint,
    one: Endpoint,
    two: Endpoint,
    ada: Live,
    crease: [Vec<u8>; 4],
}

fn files(dir: &Path) -> [Vec<u8>; 4] {
    ["0", "1", "2", "3"].map(|name| fs::read(dir.join(name)).unwrap())
}

fn past(dir: &Path, voters: &[NodeId]) -> Past {
    let [zero, one, two, customer] = endpoints(
        dir,
        "paxos",
        "one-order-paxos-delivered",
        [ZERO, ONE, TWO, ADA],
    );
    let mut ada = customer.start();
    let mut road = Road::start((ZERO, &zero), (ONE, &one));
    road.wake(ZERO);
    let order = json!({"name":{"customer":"Ada","order":1},"work":"regular"});
    let mut proposals = road.submit(&mut ada, order);

    // Open just these copies of the proposal. Don't carry any reply
    // back to Zero, even the one Zero addressed to itself.
    for &voter in voters {
        let i = proposals.iter().position(|f| f.to == voter).unwrap();
        let [held] = road
            .deliver(ZERO, proposals.remove(i))
            .try_into()
            .expect("one reply from the voter");
        assert_eq!(held.id.node, voter);
        assert_eq!(held.to, ZERO);
        assert_eq!(held.message["type"], "accepted");
    }
    road.stop();
    Past {
        zero,
        one,
        two,
        ada,
        crease: files(dir),
    }
}

fn resume(dir: &Path, mut past: Past, back: NodeId) -> u64 {
    let (returning, absent) = match back {
        ZERO => (&past.zero, 1),
        ONE => (&past.one, 0),
        _ => unreachable!(),
    };
    let mut road = Road::start((back, returning), (TWO, &past.two));
    road.wake(TWO);
    let (from, reply) = road.offer(&mut past.ada, TWO);
    road.stop();
    past.ada.stop();

    // The courier has the new ticket. Ada hasn't opened it.
    assert_eq!(from, TWO);
    assert_eq!(reply.to, ADA);
    assert_eq!(reply.message["attempt"], 8);
    let after = files(dir);
    for (id, (now, then)) in after.iter().zip(&past.crease).enumerate() {
        assert!(
            now.starts_with(then),
            "{dir:?}/{id}: changed above the crease"
        );
    }
    assert!(
        after[absent] == past.crease[absent],
        "{dir:?}/{absent}: absent desk wrote"
    );
    read::check(dir, &past.crease, &reply);
    reply.message["ticket"]["number"].as_u64().unwrap()
}

fn pair(root: &Path, case: &str, voters: &[NodeId], expected: [u64; 2]) {
    let left = root.join(format!("{case}-0"));
    let right = root.join(format!("{case}-1"));
    let a = past(&left, voters);
    let b = past(&right, voters);
    assert!(
        a.crease == b.crease,
        "{case}: different files above the crease"
    );

    let numbers = [resume(&left, a, ZERO), resume(&right, b, ONE)];
    assert_eq!(numbers, expected, "{case}");
}

#[test]
fn which_desk_comes_back() {
    let root = live::directory("mirror");
    println!("Journals: {}", root.display());
    // Old acceptors. New ticket if Zero returns, then if One returns.
    pair(&root, "00", &[], [1, 1]);
    pair(&root, "01", &[ONE], [1, 2]);
    pair(&root, "10", &[ZERO], [2, 1]);
    pair(&root, "11", &[ZERO, ONE], [2, 2]);
    read::compare(&root);
    if std::env::var_os("KEEP_MIRROR").is_none() {
        fs::remove_dir_all(root).unwrap();
    }
}
