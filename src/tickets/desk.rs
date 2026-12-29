//! A desk is one process. No effect runs inside receive: the host drains
//! the whole answer in order, or the desk dies before its next input.
use super::*;
use crate::{Desire, paxos_time, raft_time};
use serde_json::json;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    pub customer: NodeId,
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

struct Desk {
    customer: NodeId,
    office: Option<NodeId>,
    dialect: Dialect,
    protocol: Box<dyn time::Node>,
    waiting: Vec<Submit>,
    claims: BTreeMap<Slot, Option<Order>>,
    book: Book,
}

pub(crate) fn open(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn time::Node>> {
    let Config {
        customer,
        office,
        protocol,
    } = Config::deserialize(&spec.config).map_err(|e| e.to_string())?;
    if spec.node != protocol.node
        || customer == spec.node
        || office.is_some_and(|via| via == customer || via == spec.node)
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
                let order = page.ticket.as_ref().map(|t| t.order.clone());
                if page != book.enter(order)? {
                    return Err("inconsistent ticket history".into());
                }
            }
        }
    }
    let (dialect, protocol) = match protocol.algorithm.as_str() {
        paxos_time::cases::ALGORITHM => (
            Dialect::Paxos,
            paxos_time::cases::construct(&protocol, &saves)?,
        ),
        raft_time::cases::ALGORITHM => (Dialect::Raft, raft_time::construct(&protocol, &saves)?),
        _ => return Err("unsupported ticket protocol".into()),
    };
    Ok(Box::new(Desk {
        customer,
        office,
        dialect,
        protocol,
        book,
        waiting: vec![],
        claims: BTreeMap::new(),
    }))
}

impl Desk {
    // A lookup ends here. Don't wake the protocol or leave a waiter
    // for a later publication to answer.
    fn lookup(&self, ctx: &mut Context, from: NodeId, q: Lookup) {
        assert_eq!(q.via, from);
        let attempt = q.attempt;
        match self.book.issued.get(&q.lookup) {
            Some(ticket) => ctx.send(
                from,
                Reply {
                    attempt,
                    ticket: ticket.clone(),
                },
            ),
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
            let page = self.book.enter(order).expect("ticket book");
            ctx.save(Record::Published(page.clone()));
            if let Some(ticket) = page.ticket {
                self.waiting.retain(|ask| {
                    if ask.submit != ticket.order {
                        return true;
                    }
                    ctx.send(
                        self.customer,
                        Reply {
                            attempt: ask.attempt,
                            ticket: ticket.clone(),
                        },
                    );
                    false
                });
            }
        }
    }
}

impl time::Node for Desk {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let proposal;
        let input = match &input.event {
            Event::Message { from, payload }
                if *from == self.customer || self.office == Some(*from) =>
            {
                if let Ok(q) = Lookup::deserialize(payload) {
                    self.lookup(ctx, *from, q);
                    return None;
                }
                assert_eq!(*from, self.customer);
                let ask = Submit::deserialize(payload).expect("ticket request");
                proposal = Input {
                    event: self.dialect.propose(&ask.submit),
                    ..*input
                };
                self.waiting.push(ask);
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
