//! One order, one attempt, three endings. Borrow the ordinary timed
//! configurations, not the frozen progress scripts or their judgments.
use super::*;
use crate::{InputId, Simulator, scenarios, tape::Header};
use serde_json::json;
use std::io::Write;

pub(crate) const NAMES: [&str; 6] = [
    "one-order-paxos-claim",
    "one-order-paxos-held",
    "one-order-paxos-delivered",
    "one-order-raft-claim",
    "one-order-raft-held",
    "one-order-raft-delivered",
];

const ZERO: NodeId = NodeId(0);
const ADA: NodeId = NodeId(3);

pub(crate) fn header(name: &str) -> Result<Header> {
    let mut h = if name.starts_with("one-order-paxos-") {
        crate::paxos_time::cases::header("P.cold.0000")?
    } else {
        crate::raft_time::header("R.stale.0000")?
    };
    h.scenario = name.into();
    for spec in &mut h.nodes {
        spec.config = json!(desk::Config {
            customer: ADA,
            protocol: spec.clone()
        });
        spec.algorithm = DESK.into();
    }
    h.nodes.push(NodeSpec {
        node: ADA,
        algorithm: CUSTOMER.into(),
        config: json!(ZERO),
    });
    Ok(h)
}

pub(crate) fn capture(name: &str, output: Box<dyn Write>) -> Result<Simulator> {
    let mut s = Simulator::timed(header(name)?, output, scenarios::timed_factory)?;
    s.spawn_all()?;
    s.run(26)?;
    // The order reaches Zero at 27. Let One supply the deciding vote;
    // keep Two's response out of the same delivery batch.
    s.partition(NodeId(2), ZERO, 8)?;
    s.client_message(
        ADA,
        Order {
            name: Name {
                customer: "Ada".into(),
                order: 1,
            },
            work: "regular".into(),
        },
    )?;
    s.run(28)?;
    if name.ends_with("-claim") {
        // At 29 Paxos hears its own Accepted before One's. Raft counts
        // its own log already. In both answers the first effect is Commit.
        let offset = u64::from(name.starts_with("one-order-paxos-"));
        s.arm_crash(ZERO, InputId(s.next_input_id().0 + offset), 1)?;
    }
    s.run(29)?;
    // Stop Zero before its next turn (including Paxos's own Chosen).
    // Pausing the sender doesn't stop a letter already on the road.
    if !name.ends_with("-claim") {
        s.pause(ZERO)?;
    }
    if name.ends_with("-held") {
        s.partition(ZERO, ADA, 2)?;
    }
    s.run(30)?;
    s.finalize("horizon")?;
    Ok(s)
}
