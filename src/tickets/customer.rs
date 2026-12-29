//! A ticket settles an order. A reply also closes one attempt, which
//! need not be the latest attempt for that order.
use super::*;

// Parse the whole prompt before looking at Ada's notebook. The first
// exhibits used the short form when there was only one name to ask about.
#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Prompt {
    Submit(Order),
    Retry { retry: Name, at: NodeId },
    Lookup { lookup: Name, lookup_via: NodeId },
    Only { lookup_via: NodeId },
}

#[derive(PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Note {
    Asked(Submit),
    Retrying { at: NodeId, request: Submit },
    Checking(Lookup),
    Unknown(Unknown),
    Accepted(Reply),
    Duplicate(Reply),
    Misaddressed { expected: Name, reply: Reply },
}

enum Question {
    Submit(NodeId),
    Lookup(NodeId),
}

struct Waiting {
    name: Name,
    question: Question,
}

struct OrderOnPad {
    work: String,
    number: Option<u64>,
}

struct Customer {
    desk: NodeId,
    orders: BTreeMap<Name, OrderOnPad>,
    next_attempt: u64,
    pending: BTreeMap<u64, Waiting>,
}

pub(crate) fn customer(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn time::Node>> {
    let desk = NodeId::deserialize(&spec.config).map_err(|e| e.to_string())?;
    Ok(Box::new(open(desk, records)?))
}

fn open(desk: NodeId, records: &[Value]) -> Result<Customer> {
    let mut ada = Customer {
        desk,
        orders: BTreeMap::new(),
        // Deliberately distinct from both the order and the ticket.
        next_attempt: 7,
        pending: BTreeMap::new(),
    };
    for raw in records {
        let note = Note::deserialize(raw).map_err(|e| e.to_string())?;
        // Recompute the same decision from the preceding notebook.
        if let Note::Accepted(r) | Note::Duplicate(r) | Note::Misaddressed { reply: r, .. } = &note
            && ada.decide(r.clone())? != note
        {
            return Err("wrong receipt decision".into());
        }
        ada.remember(&note)?;
    }
    Ok(ada)
}

impl Customer {
    fn prompt(&self, prompt: Prompt) -> Result<Note> {
        let attempt = self.next_attempt;
        let (lookup, via) = match prompt {
            Prompt::Submit(submit) => return Ok(Note::Asked(Submit { attempt, submit })),
            Prompt::Retry { retry, at } => {
                // Reuse the work on the pad, never the old envelope.
                let entry = self.orders.get(&retry).ok_or("no such order to retry")?;
                let submit = Order {
                    name: retry,
                    work: entry.work.clone(),
                };
                return Ok(Note::Retrying {
                    at,
                    request: Submit { attempt, submit },
                });
            }
            Prompt::Lookup { lookup, lookup_via } => (lookup, lookup_via),
            Prompt::Only { lookup_via } => {
                if self.orders.len() != 1 {
                    return Err("lookup needs an order name".into());
                }
                (self.orders.keys().next().unwrap().clone(), lookup_via)
            }
        };
        Ok(Note::Checking(Lookup {
            attempt,
            lookup,
            via,
        }))
    }

    fn route(&self, attempt: u64) -> NodeId {
        match self
            .pending
            .get(&attempt)
            .expect("unrecognized attempt")
            .question
        {
            Question::Submit(desk) | Question::Lookup(desk) => desk,
        }
    }

    // Find the order by the attempt, not by the name in the reply.
    // Even a perfectly good old ticket could be on the wrong envelope.
    fn decide(&self, reply: Reply) -> Result<Note> {
        let waiting = self
            .pending
            .get(&reply.attempt)
            .ok_or("unsolicited ticket")?;
        let entry = &self.orders[&waiting.name];
        let order = &reply.ticket.order;
        if waiting.name != order.name || entry.work != order.work {
            return Ok(Note::Misaddressed {
                expected: waiting.name.clone(),
                reply,
            });
        }
        let number = reply.ticket.number;
        if number == 0 || entry.number.is_some_and(|old| old != number) {
            return Err("conflicting ticket".into());
        }
        if entry.number.is_some() {
            Ok(Note::Duplicate(reply))
        } else {
            Ok(Note::Accepted(reply))
        }
    }

    fn wait_for(&mut self, name: &Name, question: Question) {
        self.pending.insert(
            self.next_attempt,
            Waiting {
                name: name.clone(),
                question,
            },
        );
        self.next_attempt += 1;
    }

    fn remember(&mut self, note: &Note) -> Result<()> {
        match note {
            Note::Asked(ask) if ask.attempt == self.next_attempt => {
                let name = &ask.submit.name;
                if self.orders.contains_key(name) {
                    return Err("use retry for an existing order".into());
                }
                self.orders.insert(
                    name.clone(),
                    OrderOnPad {
                        work: ask.submit.work.clone(),
                        number: None,
                    },
                );
                self.wait_for(name, Question::Submit(self.desk));
            }
            Note::Retrying { at, request } if request.attempt == self.next_attempt => {
                let name = &request.submit.name;
                let entry = self.orders.get(name).ok_or("no such order to retry")?;
                if entry.work != request.submit.work {
                    return Err("a retry must keep the original work".into());
                }
                self.wait_for(name, Question::Submit(*at));
            }
            Note::Checking(q)
                if q.attempt == self.next_attempt && self.orders.contains_key(&q.lookup) =>
            {
                self.wait_for(&q.lookup, Question::Lookup(q.via));
            }
            Note::Unknown(u) => {
                let Some(Waiting {
                    name,
                    question: Question::Lookup(_),
                }) = self.pending.get(&u.attempt)
                else {
                    return Err("Unknown must answer a lookup".into());
                };
                if *name != u.unknown {
                    return Err("Unknown for a different order".into());
                }
                self.pending.remove(&u.attempt);
            }
            Note::Accepted(reply) => {
                self.orders
                    .get_mut(&reply.ticket.order.name)
                    .unwrap()
                    .number = Some(reply.ticket.number);
                self.pending.remove(&reply.attempt);
            }
            Note::Duplicate(reply) => {
                self.pending.remove(&reply.attempt);
            }
            // A mismatch closes neither the stamped attempt nor any other.
            Note::Misaddressed { .. } => (),
            _ => return Err("inconsistent customer notebook".into()),
        }
        Ok(())
    }
}

impl time::Node for Customer {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let note = match &input.event {
            Event::Start => return None,
            Event::Client(value) => {
                let prompt = Prompt::deserialize(value).expect("ticket prompt");
                self.prompt(prompt).expect("customer question")
            }
            Event::Message { from, payload } => {
                if let Ok(u) = Unknown::deserialize(payload) {
                    assert_eq!(self.route(u.attempt), *from);
                    Note::Unknown(u)
                } else {
                    let reply = Reply::deserialize(payload).expect("ticket reply");
                    assert_eq!(self.route(reply.attempt), *from);
                    self.decide(reply).expect("customer ticket")
                }
            }
            Event::Wake => unreachable!("the customer sets no timer"),
        };
        self.remember(&note).expect("customer notebook");
        ctx.save(&note);
        match &note {
            Note::Asked(ask) => ctx.send(self.desk, ask),
            Note::Retrying { at, request } => ctx.send(*at, request),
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_one_verb_and_a_closed_question() {
        let a1 = json!({"customer":"Ada","order":1});
        assert!(matches!(
            Prompt::deserialize(json!({"name":a1,"work":"regular"})),
            Ok(Prompt::Submit(_))
        ));
        assert!(matches!(
            Prompt::deserialize(json!({"retry":a1,"at":1})),
            Ok(Prompt::Retry { .. })
        ));
        assert!(matches!(
            Prompt::deserialize(json!({"lookup":a1,"lookup_via":4})),
            Ok(Prompt::Lookup { .. })
        ));
        assert!(matches!(
            Prompt::deserialize(json!({"lookup_via":4})),
            Ok(Prompt::Only { .. })
        ));
        for bad in [
            json!({"retry":a1}),
            json!({"retry":a1,"at":1,"work":"rush"}),
            json!({"retry":a1,"at":1,"lookup_via":4}),
            json!({"name":a1,"work":"regular","lookup_via":4}),
            json!({"lookup":a1,"lookup_via":4,"work":"regular"}),
            json!({"lookup_via":4,"name":a1}),
            json!({"lookup_via":4,"lookup":null}),
            json!({"lookup_via":4,"lookup":{"customer":"Ada","order":1,"work":"regular"}}),
            json!({"lookup":a1}),
            json!({"work":"regular"}),
        ] {
            assert!(Prompt::deserialize(&bad).is_err(), "accepted {bad}");
        }
    }

    #[test]
    fn retry_keeps_both_return_paths() -> Result<()> {
        let s = crate::scenarios::capture("another-desk-raft-retry", Box::new(std::io::sink()))?;
        let notes = &s.persistent()[&NodeId(3)];
        let zero = NodeId(0);
        let ada = open(zero, &notes[..2])?;
        assert_eq!(ada.route(7), zero);
        assert_eq!(ada.route(8), NodeId(1));
        let mut changed = notes[..2].to_vec();
        changed[1]["retrying"]["request"]["submit"]["work"] = json!("rush");
        assert!(open(zero, &changed).is_err());

        // Hearing from One first doesn't entitle Zero to disagree.
        let ada = open(zero, &notes[..4])?;
        assert_eq!(ada.route(7), zero);
        assert_eq!(ada.route(9), zero);
        let mut late = Reply::deserialize(&notes[4]["duplicate"]).unwrap();
        late.ticket.number = 2;
        assert!(ada.decide(late).is_err());
        assert!(open(zero, notes)?.pending.is_empty());
        Ok(())
    }

    #[test]
    fn a_rejection_in_the_notebook_closes_neither_attempt() -> Result<()> {
        // Constructor probe. Open the pad after the lookup succeeded
        // but before either direct answer arrived.
        let s = crate::scenarios::capture("two-orders-paxos-overlap", Box::new(std::io::sink()))?;
        let notes = &s.persistent()[&NodeId(3)];
        // If the office hadn't answered yet, 7 could still settle A1
        // despite two newer attempts. No preference for the latest try.
        let before = open(NodeId(0), &notes[..3])?;
        let old = Reply::deserialize(&notes[4]["duplicate"]).unwrap();
        assert!(matches!(before.decide(old)?, Note::Accepted(_)));
        let mut pad = notes[..4].to_vec();
        let ada = open(NodeId(0), &pad)?;
        assert!(
            ada.prompt(Prompt::Only {
                lookup_via: NodeId(4)
            })
            .is_err()
        );
        let mut wrong = notes[4]["duplicate"].clone();
        wrong["attempt"] = json!(8);
        pad.push(
            json!({"misaddressed":{"expected":notes[1]["asked"]["submit"]["name"],"reply":wrong}}),
        );
        let ada = open(NodeId(0), &pad)?;
        assert_eq!(ada.pending.keys().copied().collect::<Vec<_>>(), [7, 8]);
        // A2 succeeds. Even afterwards the genuine old A1 is recognizable.
        pad.push(notes[5].clone());
        pad.push(notes[4].clone());
        assert!(open(NodeId(0), &pad)?.pending.is_empty());
        pad[4] = json!({"duplicate":wrong});
        assert!(open(NodeId(0), &pad).is_err());
        Ok(())
    }
}
