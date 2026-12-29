//! One order at a ticket desk. Only the order goes into the protocol;
//! the attempt travels between the two ends of the conversation.
use crate::{
    Context, NodeId, Result, Slot,
    tape::NodeSpec,
    time::{self, Event, Input, Schedule},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

mod desk;
pub(crate) mod exhibit;
pub(crate) use desk::open;

pub(crate) const DESK: &str = "ticket-desk/1";
pub(crate) const CUSTOMER: &str = "ticket-customer/1";

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Name {
    customer: String,
    order: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Order {
    name: Name,
    work: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Submit {
    attempt: u64,
    submit: Order,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ticket {
    order: Order,
    number: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    attempt: u64,
    ticket: Ticket,
}

// Ada's notebook. In this exhibit she makes one attempt, with no timeout.
// She can check the question, not calculate the right number for herself.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Note {
    Asked(Submit),
    Accepted(Reply),
}

struct Customer {
    desk: NodeId,
    note: Option<Note>,
}

pub(crate) fn customer(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn time::Node>> {
    let desk = NodeId::deserialize(&spec.config).map_err(|e| e.to_string())?;
    let note = records
        .last()
        .map(Note::deserialize)
        .transpose()
        .map_err(|e| e.to_string())?;
    Ok(Box::new(Customer { desk, note }))
}

impl time::Node for Customer {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        match &input.event {
            Event::Start => (),
            Event::Client(order) => {
                assert!(self.note.is_none());
                // Deliberately distinct from both the order and the ticket.
                let ask = Submit {
                    attempt: 7,
                    submit: Order::deserialize(order).expect("ticket order"),
                };
                ctx.save(self.note.insert(Note::Asked(ask.clone())));
                ctx.send(self.desk, ask);
            }
            Event::Message { from, payload } => {
                let reply = Reply::deserialize(payload).expect("ticket reply");
                assert_eq!(*from, self.desk);
                let Some(Note::Asked(ask)) = &self.note else {
                    panic!("no outstanding question");
                };
                assert_eq!(reply.attempt, ask.attempt);
                assert_eq!(reply.ticket.order, ask.submit);
                assert!(reply.ticket.number > 0);
                ctx.save(self.note.insert(Note::Accepted(reply)));
            }
            Event::Wake => unreachable!("the customer sets no timer"),
        }
        None
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    slot: Slot,
    ticket: Option<Ticket>, // None advances over a no-op.
}

#[derive(Default)]
struct Book {
    cursor: u64,
    issued: BTreeMap<Name, Ticket>,
}

impl Book {
    fn enter(&mut self, order: Option<Order>) -> Result<Page> {
        let slot = Slot(self.cursor);
        let ticket = if let Some(order) = order {
            let number = self.issued.len() as u64 + 1;
            let ticket = self
                .issued
                .entry(order.name.clone())
                .or_insert_with(|| Ticket {
                    order: order.clone(),
                    number,
                });
            if ticket.order != order {
                return Err("only unchanged orders in this exhibit".into());
            }
            Some(ticket.clone())
        } else {
            None
        };
        self.cursor += 1;
        Ok(Page { slot, ticket })
    }
}
