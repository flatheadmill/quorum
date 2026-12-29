//! Orders at a ticket desk. Only the order goes into the protocol;
//! the attempt travels between the two ends of the conversation.
use crate::{
    Context, NodeId, Result, Slot,
    tape::NodeSpec,
    time::{self, Event, Input, Schedule},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

mod customer;
mod desk;
pub(crate) mod exhibit;
pub(crate) use customer::{customer, office};
pub(crate) use desk::open;

pub(crate) const DESK: &str = "ticket-desk/1";
pub(crate) const CUSTOMER: &str = "ticket-customer/1";
pub(crate) const OFFICE: &str = "ticket-office/1";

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

// Refuse the offered work under this name. Don't enclose a ticket.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Conflict {
    attempt: u64,
    conflict: Order,
}

#[derive(PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Lookup {
    attempt: u64,
    lookup: Name,
    via: NodeId,
}

#[derive(PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Unknown {
    attempt: u64,
    unknown: Name,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Page {
    Published {
        slot: Slot,
        // Explicit null is a no-op. A missing field is a damaged page.
        #[serde(deserialize_with = "Option::deserialize")]
        ticket: Option<Ticket>,
    },
    Conflict {
        slot: Slot,
        conflict: Order,
    },
}

impl Page {
    fn order(&self) -> Option<Order> {
        match self {
            Self::Published { ticket, .. } => ticket.as_ref().map(|t| t.order.clone()),
            Self::Conflict { conflict, .. } => Some(conflict.clone()),
        }
    }
}

#[derive(Default)]
struct Book {
    cursor: u64,
    issued: BTreeMap<Name, Ticket>,
}

impl Book {
    fn enter(&mut self, order: Option<Order>) -> Page {
        let slot = Slot(self.cursor);
        self.cursor += 1;
        let Some(order) = order else {
            return Page::Published { slot, ticket: None };
        };
        let number = self.issued.len() as u64 + 1;
        let ticket = self
            .issued
            .entry(order.name.clone())
            .or_insert_with(|| Ticket {
                order: order.clone(),
                number,
            });
        if ticket.order != order {
            return Page::Conflict {
                slot,
                conflict: order,
            };
        }
        Page::Published {
            slot,
            ticket: Some(ticket.clone()),
        }
    }
}
