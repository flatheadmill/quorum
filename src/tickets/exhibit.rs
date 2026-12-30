//! Ticket desk exhibits. Borrow the ordinary timed
//! configurations, not the frozen progress scripts or their judgments.
use super::*;
use crate::{InputId, Simulator, scenarios, tape::Header};
use serde_json::json;
use std::io::Write;

pub(crate) const NAMES: [&str; 26] = [
    "one-order-paxos-claim",
    "one-order-paxos-held",
    "one-order-paxos-delivered",
    "one-order-raft-claim",
    "one-order-raft-held",
    "one-order-raft-delivered",
    "come-back-paxos-claim",
    "come-back-paxos-held",
    "come-back-raft-claim",
    "come-back-raft-held",
    "two-orders-paxos-overlap",
    "two-orders-paxos-serial",
    "two-orders-raft-overlap",
    "two-orders-raft-serial",
    "another-desk-paxos-retry",
    "another-desk-raft-retry",
    "competing-offers-paxos-together",
    "competing-offers-paxos-apart",
    "competing-offers-raft-together",
    "competing-offers-raft-apart",
    "two-notebooks-paxos-ada-first",
    "two-notebooks-paxos-bob-first",
    "two-notebooks-raft-ada-first",
    "two-notebooks-raft-bob-first",
    "old-vote-paxos-regular",
    "old-vote-paxos-rush",
];

const ZERO: NodeId = NodeId(0);
const ONE: NodeId = NodeId(1);
const TWO: NodeId = NodeId(2);
const ADA: NodeId = NodeId(3);
const VIA: NodeId = NodeId(4);
const BOB: NodeId = NodeId(5);

pub(crate) fn header(name: &str) -> Result<Header> {
    let mut h = if name.contains("-paxos-") {
        crate::paxos_time::cases::header("P.cold.0000")?
    } else {
        crate::raft_time::header("R.stale.0000")?
    };
    h.scenario = name.into();
    let with_office = name.starts_with("come-back-") || name.starts_with("two-orders-");
    let with_bob = name.starts_with("two-notebooks-");
    for spec in &mut h.nodes {
        if spec.algorithm == crate::paxos_time::cases::ALGORITHM {
            spec.algorithm = crate::paxos_time::cases::PULL.into();
        }
        spec.config = json!(desk::Config {
            customer: ADA,
            other_customers: if with_bob { vec![BOB] } else { vec![] },
            office: (with_office && spec.node == ZERO).then_some(VIA),
            protocol: spec.clone()
        });
        spec.algorithm = DESK.into();
    }
    let customers: &[NodeId] = if with_bob { &[ADA, BOB] } else { &[ADA] };
    for &node in customers {
        h.nodes.push(NodeSpec {
            node,
            algorithm: CUSTOMER.into(),
            config: json!(ZERO),
        });
    }
    if with_office {
        h.nodes.push(NodeSpec {
            node: VIA,
            algorithm: OFFICE.into(),
            config: json!(customer::Office {
                desk: ZERO,
                customer: ADA
            }),
        });
    }
    Ok(h)
}

pub(crate) fn capture(name: &str, output: Box<dyn Write>) -> Result<Simulator> {
    let mut s = play(name, output)?;
    s.finalize("horizon")?;
    Ok(s)
}

fn play(name: &str, output: Box<dyn Write>) -> Result<Simulator> {
    let s = Simulator::timed(header(name)?, output, scenarios::timed_factory)?;
    run_script(name, s)
}

#[cfg(test)]
mod stamps;

fn run_script(name: &str, mut s: Simulator) -> Result<Simulator> {
    for id in [ZERO, ONE, TWO, ADA] {
        s.spawn(id)?;
    }
    if name.starts_with("old-vote-") {
        old_vote(&mut s, name.ends_with("-rush"))?;
        return Ok(s);
    }
    if name.starts_with("two-notebooks-") {
        s.spawn(BOB)?;
        two_notebooks(&mut s, name.ends_with("-ada-first"))?;
        return Ok(s);
    }
    if name.starts_with("competing-offers-") {
        competing_offers(&mut s, name.ends_with("-apart"), "regular", "rush")?;
        return Ok(s);
    }
    s.run(26)?;
    // The order reaches Zero at 27. Let One supply the deciding vote;
    // keep Two's response out of the same delivery batch.
    s.partition(TWO, ZERO, 8)?;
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
        let offset = u64::from(name.contains("-paxos-"));
        s.arm_crash(ZERO, InputId(s.next_input_id().0 + offset), 1)?;
    }
    s.run(29)?;
    // Stop Zero before its next turn (including Paxos's own Chosen).
    // Pausing the sender doesn't stop a letter already on the road.
    if !name.ends_with("-claim") {
        s.pause(ZERO)?;
    }
    let held = name.ends_with("-held")
        || name.starts_with("two-orders-")
        || name.starts_with("another-desk-");
    if held {
        s.partition(ZERO, ADA, 2)?;
    }
    s.run(30)?;
    if name.starts_with("one-order-") {
        return Ok(s);
    }
    restart_zero(&mut s, held)?;
    if name.starts_with("another-desk-") {
        another_desk(&mut s)?;
    } else {
        s.spawn(VIA)?;
        if name.starts_with("two-orders-") {
            two_orders(&mut s, name.ends_with("-overlap"))?;
        } else {
            come_back(&mut s, held)?;
        }
    }
    Ok(s)
}

fn two_notebooks(s: &mut Simulator, hold_bob: bool) -> Result<()> {
    let first = |who: &str| json!({"name":{"customer":who,"order":1},"work":"regular"});
    // Bob sends first either way. His letter can reach Zero one
    // step before Ada's or one step after. Both beat the first reply.
    s.run(25)?;
    if hold_bob {
        s.partition(BOB, ZERO, 3)?;
    }
    s.client_message(BOB, first("Bob"))?;
    s.run(26)?;
    s.client_message(ADA, first("Ada"))?;
    s.run(40)?;
    Ok(())
}

fn restart_zero(s: &mut Simulator, held: bool) -> Result<()> {
    if held {
        s.crash(ZERO)?;
        s.partition(ZERO, ADA, 60)?;
    }
    for peer in [ONE, TWO] {
        s.partition(peer, ZERO, 8)?;
        s.partition(ZERO, peer, 8)?;
    }
    // The Paxos proposer sent Chosen even to itself. Leave Zero down
    // for its delivery: a loopback is not blocked by a peer partition.
    s.run(31)?;
    s.recover(ZERO)
}

fn come_back(s: &mut Simulator, held: bool) -> Result<()> {
    s.client_message(ADA, json!({"lookup_via":VIA}))?;
    s.run(35)?;
    if !held {
        // Let the ordinary timers run after the roads reopen at 38.
        s.run(54)?;
        s.client_message(ADA, json!({"lookup_via":VIA}))?;
        s.run(58)?;
    }
    Ok(())
}

fn two_orders(s: &mut Simulator, overlap: bool) -> Result<()> {
    // Hold the submission, not its reply. The direct road back opens
    // at 90, four steps before this new question can reach Zero.
    s.partition(ADA, ZERO, 63)?;
    let second = Order {
        name: Name {
            customer: "Ada".into(),
            order: 2,
        },
        work: "regular".into(),
    };
    if overlap {
        s.client_message(ADA, &second)?;
    }
    s.client_message(
        ADA,
        json!({"lookup":{"customer":"Ada","order":1},"lookup_via":VIA}),
    )?;
    s.run(35)?;
    if !overlap {
        s.client_message(ADA, &second)?;
    }
    s.run(100)?;
    Ok(())
}

fn another_desk(s: &mut Simulator) -> Result<()> {
    // By now even the Raft follower has published A1. Keep One
    // apart from its peers for the entire rest of the exhibit.
    s.run(56)?;
    s.crash(ONE)?;
    for peer in [ZERO, TWO] {
        s.partition(peer, ONE, 45)?;
        s.partition(ONE, peer, 45)?;
    }
    s.recover(ONE)?;
    s.client_message(ADA, json!({"retry":{"customer":"Ada","order":1},"at":ONE}))?;
    s.run(58)?;

    // Keep A2 on the road until after Zero's original letter arrives.
    s.partition(ADA, ZERO, 36)?;
    s.client_message(
        ADA,
        json!({"name":{"customer":"Ada","order":2},"work":"regular"}),
    )?;
    s.run(100)?;
    Ok(())
}

fn old_vote(s: &mut Simulator, rush: bool) -> Result<()> {
    let order = |work: &str| json!({"name":{"customer":"Ada","order":1},"work":work});
    s.run(26)?;
    s.crash(ONE)?;
    s.client_message(ADA, order("regular"))?;
    s.run(27)?;
    // Stop Zero before saving its own vote. Only Two votes.
    s.arm_crash(ZERO, s.next_input_id(), 0)?;
    s.run(28)?;
    s.crash(TWO)?;
    s.run(30)?;
    s.recover(ONE)?;
    s.run(48)?;
    s.recover(ZERO)?;
    // One and Zero can decide either way without Two.
    let prompt = if rush {
        json!({"offer":order("rush"),"at":ONE})
    } else {
        json!({"retry":order("regular"),"at":ONE})
    };
    s.client_message(ADA, prompt)?;
    s.run(61)?;
    s.recover(TWO)?;
    s.run(75)?;
    Ok(())
}

fn competing_offers(s: &mut Simulator, apart: bool, first: &str, second: &str) -> Result<()> {
    let offer = |work: &str, at: NodeId| json!({"offer":{"name":{"customer":"Ada","order":1},"work":work},"at":at});
    if apart {
        // One sees this offer before Zero sees either one.
        s.run(25)?;
        s.client_message(ADA, offer(second, ONE))?;
    }
    s.run(26)?;
    s.client_message(ADA, offer(first, ZERO))?;
    if !apart {
        s.client_message(ADA, offer(second, ZERO))?;
    }

    // Give both answers time to arrive before asking for the very
    // work that was refused, this time under a different name.
    s.run(36)?;
    s.client_message(
        ADA,
        json!({"name":{"customer":"Ada","order":2},"work":second}),
    )?;
    s.run(46)?;
    if apart {
        // Let One lead. Did its protocol keep the refused offer?
        // Don't let the next question supply a missing step.
        s.crash(ZERO)?;
        s.run(86)?;
        s.client_message(
            ADA,
            json!({"offer":{"name":{"customer":"Ada","order":3},"work":first},"at":ONE}),
        )?;
        s.run(100)?;
    }
    Ok(())
}

#[test]
fn work_has_no_priority() -> Result<()> {
    // Run both scripts again with the work labels exchanged. The swap
    // must account for every differing byte, even in the protocol mail.
    for name in NAMES.iter().filter(|n| n.starts_with("competing-offers-")) {
        let original = capture(name, Box::new(std::io::sink()))?;
        let mut swapped = Simulator::timed(
            header(name)?,
            Box::new(std::io::sink()),
            scenarios::timed_factory,
        )?;
        swapped.spawn_all()?;
        competing_offers(&mut swapped, name.ends_with("-apart"), "rush", "regular")?;
        swapped.finalize("horizon")?;
        assert_eq!(swapped.rows().len(), original.rows().len());
        for (a, b) in original.rows().iter().zip(swapped.rows()) {
            let expected = serde_json::to_string(a)
                .unwrap()
                .replace("\"rush\"", "\"TEMP\"")
                .replace("\"regular\"", "\"rush\"")
                .replace("\"TEMP\"", "\"regular\"");
            assert_eq!(serde_json::to_string(b).unwrap(), expected, "{name}");
        }
    }
    Ok(())
}

// The exhibit stops with a real reply pending. Let it through without
// any new request: another delivery is not another acceptance.
#[test]
fn when_the_road_reopens() -> Result<()> {
    use crate::{projection::Tape, replay, tape};
    for name in ["come-back-paxos-held", "come-back-raft-held"] {
        let mut s = play(name, Box::new(std::io::sink()))?;
        let accepted = s.persistent()[&ADA][2]["accepted"].clone();
        s.run(90)?;
        s.finalize("horizon")?;
        let t = Tape::read(&tape::encode(s.rows()))?;
        replay::timed(&t, replay::Mode::Strict, scenarios::timed_factory)?;
        let notes = &t.projection.persistent[&ADA];
        assert_eq!(notes.len(), 4);
        assert_eq!(accepted["attempt"], 8);
        assert_eq!(
            notes[3],
            json!({"duplicate":{"attempt":7,"ticket":accepted["ticket"]}})
        );
        let h = t.projection.header.as_ref().unwrap();
        let ada = h.nodes.iter().find(|s| s.node == ADA).unwrap();
        scenarios::timed_factory(ada, notes)?;
        let mut conflict = notes.clone();
        conflict[3]["duplicate"]["ticket"]["number"] = json!(2);
        assert!(scenarios::timed_factory(ada, &conflict).is_err());
    }
    Ok(())
}
