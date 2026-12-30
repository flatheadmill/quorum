//! A desk is one process. No effect runs inside receive: the host drains
//! the whole answer in order, or the desk dies before its next input.
use super::*;
use crate::{Desire, paxos_time, raft_time};
use serde_json::json;
use std::collections::BTreeSet;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    pub customer: NodeId,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub other_customers: Vec<NodeId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub office: Option<NodeId>,
    pub protocol: NodeSpec,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Record {
    Protocol(Value),
    Published(Page),
}

impl Ticket {
    fn reply(&self, attempt: u64) -> Reply {
        Reply {
            attempt,
            ticket: self.clone(),
        }
    }

    fn answer(&self, ctx: &mut Context, to: NodeId, ask: Submit) {
        let attempt = ask.attempt;
        if self.order == ask.submit {
            ctx.send(to, self.reply(attempt));
        } else {
            let conflict = ask.submit;
            ctx.send(to, Conflict { attempt, conflict });
        }
    }
}

enum Dialect {
    Paxos,
    Raft,
}

impl Dialect {
    fn propose(&self, order: &Order) -> Event {
        Event::Client(match self {
            Self::Paxos => json!(paxos_time::wire::Message::Propose {
                value: json!(order)
            }),
            Self::Raft => json!(order),
        })
    }

    fn order(&self, entry: Value) -> Option<Order> {
        use raft_time::wire::Entry;
        let value = match self {
            Self::Paxos => entry,
            Self::Raft => match Entry::try_from(entry).expect("Raft entry") {
                Entry::Noop => return None,
                Entry::Command(v) => v,
            },
        };
        Some(serde_json::from_value(value).expect("chosen ticket order"))
    }
}

// The name selects the binding. Only the incoming letter tells us
// where to send it. Two notebooks can both be waiting on attempt 7.
struct Waiter {
    from: NodeId,
    ask: Submit,
}

struct Desk {
    customers: BTreeSet<NodeId>,
    office: Option<NodeId>,
    dialect: Dialect,
    protocol: Box<dyn time::Node>,
    waiting: Vec<Waiter>,
    claims: BTreeMap<Slot, Option<Order>>,
    book: Book,
}

pub(crate) fn open(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn time::Node>> {
    Ok(Box::new(restore(spec, records)?))
}

fn restore(spec: &NodeSpec, records: &[Value]) -> Result<Desk> {
    let Config {
        customer,
        other_customers,
        office,
        protocol,
    } = Config::deserialize(&spec.config).map_err(|e| e.to_string())?;
    let mut customers = BTreeSet::from([customer]);
    for other in other_customers {
        if !customers.insert(other) {
            return Err("repeated ticket customer".into());
        }
    }
    if spec.node != protocol.node
        || customers.contains(&spec.node)
        || office.is_some_and(|via| customers.contains(&via) || via == spec.node)
    {
        return Err("invalid ticket desk identity".into());
    }
    // No copy of the world's claim index. Only fulfilled local Saves
    // survive. Neither unanswered routes nor sparse claims are durable.
    let mut saves = Vec::new();
    let mut book = Book::default();
    for raw in records {
        match Record::deserialize(raw).map_err(|e| e.to_string())? {
            Record::Protocol(v) => saves.push(v),
            Record::Published(page) => {
                if page != book.enter(page.order()) {
                    return Err("inconsistent ticket history".into());
                }
            }
        }
    }
    let (dialect, protocol) = match protocol.algorithm.as_str() {
        paxos_time::cases::PULL => (
            Dialect::Paxos,
            paxos_time::cases::desk(&protocol, &saves, book.cursor)?,
        ),
        paxos_time::cases::ALGORITHM => (
            Dialect::Paxos,
            paxos_time::cases::construct(&protocol, &saves)?,
        ),
        raft_time::cases::ALGORITHM => (Dialect::Raft, raft_time::construct(&protocol, &saves)?),
        _ => return Err("unsupported ticket protocol".into()),
    };
    Ok(Desk {
        customers,
        office,
        dialect,
        protocol,
        book,
        waiting: vec![],
        claims: BTreeMap::new(),
    })
}

impl Desk {
    // A lookup ends here. Don't wake the protocol or leave a waiter
    // for a later publication to answer.
    fn lookup(&self, ctx: &mut Context, from: NodeId, q: Lookup) {
        assert_eq!(q.via, from);
        let attempt = q.attempt;
        match self.book.issued.get(&q.lookup) {
            Some(ticket) => ctx.send(from, ticket.reply(attempt)),
            None => ctx.send(
                from,
                Unknown {
                    attempt,
                    unknown: q.lookup,
                },
            ),
        }
    }

    fn claim(&mut self, ctx: &mut Context, slot: Slot, entry: Value) {
        if slot.0 < self.book.cursor {
            return;
        }
        let order = self.dialect.order(entry);
        self.claims.insert(slot, order);
        while let Some(order) = self.claims.remove(&Slot(self.book.cursor)) {
            let page = self.book.enter(order);
            ctx.save(Record::Published(page.clone()));
            if let Page::Published {
                ticket: Some(ticket),
                ..
            } = page
            {
                // This binding settles every offer for the name. An
                // incompatible offer might never get a slot of its own.
                // Send refusals first so the two decisions can be cut apart.
                let (matching, refused): (Vec<_>, Vec<_>) = self
                    .waiting
                    .extract_if(.., |w| w.ask.submit.name == ticket.order.name)
                    .partition(|w| w.ask.submit == ticket.order);
                for Waiter { from, ask } in refused.into_iter().chain(matching) {
                    ticket.answer(ctx, from, ask);
                }
            }
        }
    }
}

impl time::Node for Desk {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let proposal;
        let input = match &input.event {
            Event::Message { from, payload }
                if self.customers.contains(from) || self.office == Some(*from) =>
            {
                if let Ok(q) = Lookup::deserialize(payload) {
                    self.lookup(ctx, *from, q);
                    return None;
                }
                assert!(self.customers.contains(from));
                let ask = Submit::deserialize(payload).expect("ticket request");
                // A published name has a final binding. Answer on this
                // new route before registering a waiter or proposing.
                if let Some(ticket) = self.book.issued.get(&ask.submit.name) {
                    ticket.answer(ctx, *from, ask);
                    return None;
                }
                proposal = Input {
                    event: self.dialect.propose(&ask.submit),
                    ..*input
                };
                self.waiting.push(Waiter { from: *from, ask });
                &proposal
            }
            Event::Client(_) => panic!("orders must come from the customer"),
            _ => input,
        };
        let mut desires = vec![];
        let schedule = self
            .protocol
            .receive(&mut Context::new(ctx.node_id, &mut desires), input);
        for desire in desires {
            match desire {
                Desire::Send { to, message } => ctx.send(to, message),
                Desire::Save { record } => ctx.save(Record::Protocol(record)),
                Desire::Commit { slot, entry } => {
                    ctx.commit(slot, &entry);
                    self.claim(ctx, slot, entry);
                }
            }
        }
        schedule
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        InputId,
        projection::Projection,
        scenarios,
        time::{LocalTime, Node},
    };

    const ONE: NodeId = NodeId(1);
    const ADA: NodeId = NodeId(3);

    fn turn(desk: &mut Desk, tick: u64, event: Event) -> (Vec<Desire>, Option<Schedule>) {
        let input = Input {
            input_id: InputId(tick),
            observed_at: LocalTime(tick),
            to: ONE,
            event,
        };
        let mut out = vec![];
        let schedule = desk.receive(&mut Context::new(ONE, &mut out), &input);
        (out, schedule)
    }

    fn ask(payload: Value) -> Event {
        Event::Message { from: ADA, payload }
    }

    #[test]
    fn the_name_is_not_a_return_address() -> Result<()> {
        const BOB: NodeId = NodeId(5);
        let name = json!({"customer":"Ada","order":1});
        let regular = json!({"name":name,"work":"regular"});
        let rush = json!({"name":name,"work":"rush"});
        let ticket = json!({"number":1,"order":regular});
        for protocol in ["paxos", "raft"] {
            let h = scenarios::header(&format!("two-notebooks-{protocol}-bob-first"))?;
            let spec = h.nodes.iter().find(|s| s.node == ONE).unwrap();
            for attempt in [7, 107] {
                // Both letters say Ada. Only the incoming path can
                // tell the desk whom to refuse when regular wins.
                let mut desk = restore(spec, &[])?;
                turn(&mut desk, 0, Event::Start);
                turn(
                    &mut desk,
                    1,
                    Event::Message {
                        from: BOB,
                        payload: json!({"attempt":attempt,"submit":rush}),
                    },
                );
                turn(&mut desk, 2, ask(json!({"attempt":7,"submit":regular})));
                let entry = if protocol == "raft" {
                    json!(["cmd", regular])
                } else {
                    regular.clone()
                };
                let mut out = vec![];
                desk.claim(&mut Context::new(ONE, &mut out), Slot(0), entry);
                assert!(desk.waiting.is_empty());
                assert_eq!(
                    out,
                    [
                        Desire::Save {
                            record: json!({"published":{"slot":0,"ticket":ticket}})
                        },
                        Desire::Send {
                            to: BOB,
                            message: json!({"attempt":attempt,"conflict":rush})
                        },
                        Desire::Send {
                            to: ADA,
                            message: json!({"attempt":7,"ticket":ticket})
                        },
                    ]
                );
            }
        }
        Ok(())
    }

    #[test]
    fn distinct_customer_roads() -> Result<()> {
        let h = scenarios::header("two-notebooks-paxos-ada-first")?;
        let mut spec = h.nodes.into_iter().find(|s| s.node == ONE).unwrap();
        spec.config["office"] = json!(4);
        restore(&spec, &[])?;
        for other in [ONE, ADA, NodeId(4)] {
            spec.config["other_customers"] = json!([other]);
            assert!(restore(&spec, &[]).is_err());
        }
        Ok(())
    }

    #[test]
    fn a_vote_is_not_a_binding() -> Result<()> {
        let name = json!({"customer":"Ada","order":1});
        for protocol in ["paxos", "raft"] {
            let film = format!("another-desk-{protocol}-retry");
            let s = scenarios::capture(&film, Box::new(std::io::sink()))?;
            let end = s.rows().partition_point(|r| r.when <= 28);
            let p = Projection::from_rows(&s.rows()[..end])?;
            let h = p.header.unwrap();
            let spec = h.nodes.iter().find(|s| s.node == ONE).unwrap();
            // One has already saved A1 in its protocol records, but
            // hasn't published it. Neither ticket nor refusal is due.
            let saves = &p.persistent[&ONE];
            let record = &saves.last().unwrap()["protocol"];
            let order = json!({"name":name, "work":"regular"});
            if protocol == "paxos" {
                assert_eq!(record["value"], order);
            } else {
                assert_eq!(record["entry"], json!(["cmd", order]));
            }
            for work in ["regular", "rush"] {
                let mut desk = restore(spec, saves)?;
                turn(&mut desk, 28, Event::Start);
                let lookup = ask(json!({"attempt":8,"lookup":name,"via":ADA}));
                let message = json!({"attempt":8,"unknown":name});
                assert_eq!(
                    turn(&mut desk, 29, lookup),
                    (vec![Desire::Send { to: ADA, message }], None)
                );
                assert!(desk.waiting.is_empty());
                let submit = ask(json!({"attempt":9,"submit":{"name":name,"work":work}}));
                let (out, _) = turn(&mut desk, 30, submit);
                assert!(
                    !out.iter()
                        .any(|d| matches!(d, Desire::Send { to: ADA, .. }))
                );
                assert_eq!(desk.waiting.len(), 1);
            }
        }
        Ok(())
    }

    struct NoProposals;

    impl Node for NoProposals {
        fn receive(&mut self, _: &mut Context, _: &Input) -> Option<Schedule> {
            panic!("known order reached the protocol");
        }
    }

    #[test]
    fn known_name_is_not_enough() -> Result<()> {
        let name = json!({"customer":"Ada","order":1});
        let regular = json!({"name":name,"work":"regular"});
        let rush = json!({"name":name,"work":"rush"});
        let ticket = json!({"order":regular,"number":1});
        for protocol in ["paxos", "raft"] {
            let film = format!("another-desk-{protocol}-retry");
            let h = scenarios::header(&film)?;
            let spec = h.nodes.iter().find(|s| s.node == ONE).unwrap();
            let s = scenarios::capture(&film, Box::new(std::io::sink()))?;
            let recover = s
                .rows()
                .iter()
                .find(|r| r.what == "recover" && r.fields["node"] == ONE.0)
                .unwrap();
            let count: usize = recover.get("save_count")?;
            let mut desk = restore(spec, &s.persistent()[&ONE][..count])?;
            turn(&mut desk, recover.when, Event::Start);

            // Isolation could hide a second proposal. Fail even on a
            // silent call, and inspect waiters as well as effects.
            desk.protocol = Box::new(NoProposals);
            let cursor = desk.book.cursor;
            for (tick, attempt, submit, message) in [
                (57, 8, &rush, json!({"attempt":8,"conflict":rush})),
                (58, 9, &regular, json!({"attempt":9,"ticket":ticket})),
            ] {
                let request = ask(json!({"attempt":attempt,"submit":submit}));
                assert_eq!(
                    turn(&mut desk, tick, request),
                    (vec![Desire::Send { to: ADA, message }], None)
                );
                assert!(desk.waiting.is_empty());
                assert_eq!(desk.book.cursor, cursor);
            }
        }
        Ok(())
    }

    // Feed the service a chosen sequence, not a claim that Raft
    // delivers out of order. No waiting customer at this replica.
    #[test]
    fn later_offer_arrives_first() -> Result<()> {
        for protocol in ["paxos", "raft"] {
            let h = scenarios::header(&format!("another-desk-{protocol}-retry"))?;
            let spec = h.nodes.iter().find(|s| s.node == ONE).unwrap();
            for (first, later) in [("regular", "rush"), ("rush", "regular")] {
                let mut desk = restore(spec, &[])?;
                let order =
                    |n, work: &str| json!({"name":{"customer":"Ada","order":n},"work":work});
                let entry = |o: Value| {
                    if protocol == "raft" {
                        json!(["cmd", o])
                    } else {
                        o
                    }
                };
                let mut out = vec![];
                for (slot, value) in [(1, order(1, later)), (2, order(2, "regular"))] {
                    desk.claim(&mut Context::new(ONE, &mut out), Slot(slot), entry(value));
                }
                assert!(out.is_empty());
                assert_eq!(desk.book.cursor, 0);
                let lookup =
                    ask(json!({"attempt":7,"lookup":{"customer":"Ada","order":1},"via":ADA}));
                let (reply, _) = turn(&mut desk, 27, lookup);
                assert!(
                    matches!(&reply[..], [Desire::Send {to: ADA, message}] if message.get("unknown").is_some())
                );
                desk.claim(
                    &mut Context::new(ONE, &mut out),
                    Slot(0),
                    entry(order(1, first)),
                );
                let pages = out
                    .into_iter()
                    .map(|d| match d {
                        Desire::Save { record } => record,
                        _ => panic!("no return path at this desk"),
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    pages[1],
                    json!({"published":{"slot":1,"conflict":order(1,later)}})
                );
                // At each possible cut a fresh reader has only that prefix.
                // Re-deliver all claims in reverse, including old slots.
                for cut in 0..=pages.len() {
                    let mut reader = restore(spec, &pages[..cut])?;
                    let mut effects = vec![];
                    for (slot, value) in [
                        (2, order(2, "regular")),
                        (1, order(1, later)),
                        (0, order(1, first)),
                    ] {
                        reader.claim(
                            &mut Context::new(ONE, &mut effects),
                            Slot(slot),
                            entry(value),
                        );
                    }
                    let suffix = pages[cut..]
                        .iter()
                        .map(|record| Desire::Save {
                            record: record.clone(),
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(effects, suffix);
                }
                let reopened = restore(spec, &pages)?;
                for d in [&desk, &reopened] {
                    assert_eq!(d.book.cursor, 3);
                    for (n, work) in [(1, first), (2, "regular")] {
                        let o = Order::deserialize(order(n, work)).unwrap();
                        let ticket = &d.book.issued[&o.name];
                        assert_eq!(ticket.order, o);
                        assert_eq!(ticket.number, n);
                    }
                }
            }
        }
        Ok(())
    }
}
