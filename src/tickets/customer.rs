//! Ada keeps the original order while asking about it. A negative
//! answer closes just that lookup, not the original question.
use super::*;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Note {
    Asked(Submit),
    Checking(Lookup),
    Unknown(Unknown),
    Accepted(Reply),
    Duplicate(Reply),
}

enum Waiting {
    Submit,
    Lookup(NodeId),
}

struct Customer {
    desk: NodeId,
    order: Option<Order>,
    next_attempt: u64,
    pending: BTreeMap<u64, Waiting>,
    answer: Option<Ticket>,
}

pub(crate) fn customer(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn time::Node>> {
    let mut ada = Customer {
        desk: NodeId::deserialize(&spec.config).map_err(|e| e.to_string())?,
        order: None,
        // Deliberately distinct from both the order and the ticket.
        next_attempt: 7,
        pending: BTreeMap::new(),
        answer: None,
    };
    for raw in records {
        ada.remember(&Note::deserialize(raw).map_err(|e| e.to_string())?)?;
    }
    Ok(Box::new(ada))
}

impl Customer {
    fn route(&self, attempt: u64) -> NodeId {
        match self.pending.get(&attempt).expect("unrecognized attempt") {
            Waiting::Submit => self.desk,
            Waiting::Lookup(via) => *via,
        }
    }

    fn remember(&mut self, note: &Note) -> Result<()> {
        match note {
            Note::Asked(ask) if self.order.is_none() && ask.attempt == self.next_attempt => {
                self.order = Some(ask.submit.clone());
                self.pending.insert(ask.attempt, Waiting::Submit);
                self.next_attempt += 1;
            }
            Note::Checking(q)
                if q.attempt == self.next_attempt
                    && self.order.as_ref().is_some_and(|o| o.name == q.lookup) =>
            {
                self.pending.insert(q.attempt, Waiting::Lookup(q.via));
                self.next_attempt += 1;
            }
            Note::Unknown(u) if self.order.as_ref().is_some_and(|o| o.name == u.unknown) => {
                if !matches!(self.pending.remove(&u.attempt), Some(Waiting::Lookup(_))) {
                    return Err("Unknown must answer a lookup".into());
                }
            }
            Note::Accepted(reply)
                if self.order.as_ref() == Some(&reply.ticket.order)
                    && reply.ticket.number > 0
                    && self.answer.is_none() =>
            {
                self.pending
                    .remove(&reply.attempt)
                    .ok_or("unsolicited ticket")?;
                self.answer = Some(reply.ticket.clone());
            }
            Note::Duplicate(reply) => {
                if self.answer.as_ref() != Some(&reply.ticket) {
                    return Err("conflicting ticket".into());
                }
                self.pending
                    .remove(&reply.attempt)
                    .ok_or("unsolicited duplicate")?;
            }
            _ => return Err("inconsistent customer notebook".into()),
        }
        Ok(())
    }
}

impl time::Node for Customer {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let note = match &input.event {
            Event::Start => return None,
            Event::Client(prompt) => match &self.order {
                None => Note::Asked(Submit {
                    attempt: self.next_attempt,
                    submit: Order::deserialize(prompt).expect("ticket order"),
                }),
                Some(order) => Note::Checking(Lookup {
                    attempt: self.next_attempt,
                    lookup: order.name.clone(),
                    via: NodeId::deserialize(&prompt["lookup_via"]).expect("lookup route"),
                }),
            },
            Event::Message { from, payload } => {
                if let Ok(u) = Unknown::deserialize(payload) {
                    assert_eq!(self.route(u.attempt), *from);
                    Note::Unknown(u)
                } else {
                    let reply = Reply::deserialize(payload).expect("ticket reply");
                    assert_eq!(self.route(reply.attempt), *from);
                    if self.answer.is_some() {
                        Note::Duplicate(reply)
                    } else {
                        Note::Accepted(reply)
                    }
                }
            }
            Event::Wake => unreachable!("the customer sets no timer"),
        };
        self.remember(&note).expect("customer notebook");
        ctx.save(&note);
        match &note {
            Note::Asked(ask) => ctx.send(self.desk, ask),
            Note::Checking(q) => ctx.send(q.via, q),
            _ => (),
        }
        None
    }
}

// A second path between the same two participants. The office doesn't
// read the letters, keep a notebook or get a vote.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Office {
    pub desk: NodeId,
    pub customer: NodeId,
}

pub(crate) fn office(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn time::Node>> {
    let office = Office::deserialize(&spec.config).map_err(|e| e.to_string())?;
    if !records.is_empty()
        || office.desk == office.customer
        || [office.desk, office.customer].contains(&spec.node)
    {
        return Err("invalid ticket office".into());
    }
    Ok(Box::new(office))
}

impl time::Node for Office {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        match &input.event {
            Event::Start => (),
            Event::Message { from, payload } if *from == self.customer => {
                ctx.send(self.desk, payload)
            }
            Event::Message { from, payload } if *from == self.desk => {
                ctx.send(self.customer, payload)
            }
            _ => panic!("unexpected office input"),
        }
        None
    }
}
