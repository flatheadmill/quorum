//! What can the two survivors tell us about the old ballot?
use super::*;

enum Route {
    WithholdSelf,
    HoldReply,
    Deliver,
}

pub fn play(root: &Path) {
    run(&root.join("A"), Route::WithholdSelf);
    run(&root.join("B"), Route::HoldReply);
    run(&root.join("C"), Route::Deliver);
}

fn run(dir: &Path, route: Route) {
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
    let [request] = ada
        .input(|observed_at| Service::Prompt {
            observed_at,
            value: order.clone(),
        })
        .try_into()
        .expect("one order");
    assert_eq!(request.to, ZERO);
    let mut sent = road.desks.get_mut(&ZERO).unwrap().hear(ADA, request);

    // Zero needed its own mail during the election. Only now do
    // we set aside its letter to itself. One still gets its letter.
    let held = if matches!(route, Route::WithholdSelf) {
        let i = sent.iter().position(|f| f.to == ZERO).unwrap();
        sent.remove(i);
        assert!(road.drain(ZERO, sent).is_empty());
        None
    } else {
        let [reply] = road.drain(ZERO, sent).try_into().expect("one reply");
        if matches!(route, Route::HoldReply) {
            Some(reply)
        } else {
            open(&mut ada, reply, ZERO, 7, 1);
            None
        }
    };
    road.stop();

    // Start a new bag. In particular, don't forward Zero's Chosens.
    let mut survivors = Road::start((ONE, &one), (TWO, &two));
    survivors.wake(TWO);
    survivors.stop();
    ada.stop();

    // Evidence in the courier's hands, not a Send read back from disk.
    if let Some((from, reply)) = held {
        assert_eq!(from, ZERO);
        assert_eq!(reply.id.node, from);
        assert_eq!(reply.to, ADA);
        assert_eq!(
            reply.message,
            json!({"attempt":7,"ticket":{"order":order,"number":1}})
        );
    }
}
