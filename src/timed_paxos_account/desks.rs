//! A ticket desk doesn't expose the Propose that the bare account
//! starts from. Don't infer one from a customer letter. Start each
//! proposal at an actual Accept Send. A real decision need not be
//! an authorized order, or have reached anyone's book.
use super::*;
use crate::paxos_time::wire::Pull;
use Message::*;

#[cfg(test)]
mod tests;

const QUORUM: usize = 2;

/// The campaigns still open at the end of the supplied tape.
pub struct Desks {
    active: BTreeMap<NodeId, Campaign>,
}

impl Desks {
    /// Longest contiguous vector from slot zero for which this owner
    /// has heard a majority in this life. It can be empty, even if the
    /// campaign has decided later slots.
    pub fn prefix(&self, ballot: Ballot, life: Incarnation) -> Result<Vec<Value>> {
        let c = self
            .active
            .get(&ballot.1)
            .filter(|c| c.ballot == ballot && c.reservation.life == life && c.ready())
            .ok_or("no such live, ready campaign")?;
        Ok(c.slots
            .values()
            .take(c.prefix_len())
            .map(|p| p.value.clone())
            .collect())
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum DeskSave {
    Published { slot: Slot },
    Protocol(Record),
}

struct Question {
    from: NodeId,
    ballot: Ballot,
    slot: Slot,
}

struct SlotVotes {
    value: Value,
    heard: BTreeMap<NodeId, Vote>,
}

struct Campaign {
    ballot: Ballot,
    reservation: Site,
    promises: BTreeMap<NodeId, Vote>,
    adopted: BTreeMap<Slot, Report>,
    slots: BTreeMap<Slot, SlotVotes>,
}

impl Campaign {
    fn prefix_len(&self) -> usize {
        let mut len = 0;
        for (&slot, p) in &self.slots {
            if slot.0 != len as u64 || p.heard.len() < QUORUM {
                break;
            }
            len += 1;
        }
        len
    }

    fn ready(&self) -> bool {
        self.promises.len() == QUORUM
    }

    // Only the first two distinct promises supply the adoption set.
    fn promise(&mut self, v: Vote, reports: &[Report]) {
        let from = v.reply_send.node;
        if self.ready() || self.promises.contains_key(&from) {
            return;
        }
        self.promises.insert(from, v);
        for r in reports {
            if self
                .adopted
                .get(&r.slot)
                .is_none_or(|old| old.ballot < r.ballot)
            {
                self.adopted.insert(r.slot, r.clone());
            }
        }
    }

    fn offer(&mut self, slot: Slot, value: &Value) -> Result<()> {
        if self.adopted.get(&slot).is_some_and(|r| r.value != *value) {
            return Err("Accept contradicts the promise quorum".into());
        }
        let p = self.slots.entry(slot).or_insert_with(|| SlotVotes {
            value: value.clone(),
            heard: BTreeMap::new(),
        });
        if p.value != *value {
            return Err("two values for one ballot and slot".into());
        }
        Ok(())
    }

    // The second distinct reply dispatch, not the second vote on disk.
    fn authority(&self, slot: Slot, value: &Value) -> Result<Site> {
        self.slots
            .get(&slot)
            .filter(|p| p.value == *value && p.heard.len() == QUORUM)
            .and_then(|p| p.heard.values().map(|v| v.dispatch).max_by_key(|s| s.line))
            .ok_or("no heard majority for this value".into())
    }

    fn send(&mut self, m: &Message) -> Result<Site> {
        let b = self.ballot;
        match m {
            Announce { ballot }
            | Prepare {
                ballot,
                from_slot: Slot(0),
            } if *ballot == b => (),
            Heartbeat { ballot } if *ballot == b && self.ready() => (),
            Accept {
                ballot,
                slot,
                value,
            } if *ballot == b && self.ready() => self.offer(*slot, value)?,
            Chosen {
                ballot,
                slot,
                value,
            } if *ballot == b => return self.authority(*slot, value),
            _ => return Err("unearned campaign Send".into()),
        }
        Ok(self.reservation)
    }
}

#[derive(Default)]
struct Reader {
    pull: bool,
    published: BTreeMap<NodeId, u64>,
    questions: BTreeMap<MessageId, Question>,
    disks: BTreeMap<NodeId, Durable>,
    active: BTreeMap<NodeId, Campaign>,
    packets: BTreeMap<MessageId, Packet>,
}

impl Reader {
    fn save(&mut self, s: Site, r: Record, parent: &Event) -> Result<()> {
        let disk = self.disks.entry(s.node).or_default();
        if let Record::CampaignReserved { ballot: b } = r {
            if parent.why != "wake"
                || b.1 != s.node
                || b.0 == 0
                || b.0 == u64::MAX
                || disk.reserved.is_some_and(|(old, _)| old >= b)
                || disk.promise.is_some_and(|(old, _)| old >= b)
                || self.active.contains_key(&s.node)
            {
                return Err("invalid reservation".into());
            }
            disk.reserved = Some((b, s));
            self.active.insert(
                s.node,
                Campaign {
                    ballot: b,
                    reservation: s,
                    promises: BTreeMap::new(),
                    adopted: BTreeMap::new(),
                    slots: BTreeMap::new(),
                },
            );
            return Ok(());
        }
        // Projection joins the result to its parent_input_id. It also
        // certifies this dispatch's envelope against the original Send.
        let request = self
            .packets
            .get(&parent.get("message_id")?)
            .ok_or("no request for Save")?;
        match (r, &request.message) {
            (
                Record::Promised {
                    ballot: b,
                    from_slot: Slot(0),
                },
                Prepare { ballot, .. } | Accept { ballot, .. },
            ) if *ballot == b && disk.promise.is_none_or(|(old, _)| old < b) => {
                disk.promise = Some((b, s))
            }
            (
                Record::Accepted {
                    ballot,
                    slot,
                    value,
                },
                Accept {
                    ballot: b,
                    slot: i,
                    value: x,
                },
            ) if (b, i, x) == (&ballot, &slot, &value)
                && disk.promise.is_some_and(|(top, _)| top == ballot)
                && disk
                    .suffix
                    .get(&slot)
                    .is_none_or(|(old, _)| old.ballot < ballot) =>
            {
                let vote = Report {
                    ballot,
                    slot,
                    value,
                };
                disk.suffix.insert(slot, (vote, s));
            }
            _ => return Err("Save without matching request and promise".into()),
        }
        Ok(())
    }

    // Judge replies at Send. A retry can be backed by an older Save;
    // a later vote cannot be used to excuse an earlier reply.
    fn backing(&self, n: NodeId, to: NodeId, request: MessageId, reply: &Message) -> Result<Site> {
        let q = self.packets.get(&request).ok_or("reply without request")?;
        let disk = self.disks.get(&n).ok_or("reply without disk")?;
        let (top, promise) = disk.promise.ok_or("reply without promise")?;
        if q.to != n || q.send.node != to {
            return Err("wrong reply path".into());
        }
        match (&q.message, reply) {
            (
                Prepare { ballot: b, .. },
                Promise {
                    ballot,
                    from_slot: Slot(0),
                    accepted,
                },
            ) if b == ballot && top == *b && disk.suffix.values().map(|(r, _)| r).eq(accepted) => {
                Ok(promise)
            }
            (
                Accept {
                    ballot: b,
                    slot: i,
                    value: x,
                },
                Accepted {
                    ballot,
                    slot,
                    value,
                },
            ) if (b, i, x) == (ballot, slot, value) && top == *b => {
                let (r, site) = disk.suffix.get(slot).ok_or("reply without vote")?;
                if r.ballot != *ballot || r.value != *value {
                    return Err("reply contradicts durable vote".into());
                }
                Ok(*site)
            }
            (
                Prepare { ballot, .. } | Accept { ballot, .. },
                Nack {
                    rejected_ballot,
                    promised_ballot,
                },
            ) if ballot == rejected_ballot && top == *promised_ballot && top > *ballot => {
                Ok(promise)
            }
            _ => Err("reply contradicts request or disk".into()),
        }
    }

    fn ask(&mut self, id: MessageId, to: NodeId, q: Question, parent: &Event) -> Result<()> {
        let Pull::Heartbeat { ballot, prefix_len } = parent.get("message")? else {
            return Err("Ask without heartbeat".into());
        };
        if q.ballot != ballot
            || to != ballot.1
            || to == q.from
            || parent.get::<NodeId>("from")? != to
            || q.slot.0 >= prefix_len
            || q.slot.0 != self.published.get(&q.from).copied().unwrap_or(0)
        {
            return Err("Ask not for first missing position under this hint".into());
        }
        self.questions.insert(id, q);
        Ok(())
    }

    fn send(&mut self, r: &Event, s: Site, to: NodeId, parent: &Event) -> Result<()> {
        // A hint explains a question, never a vote or a claim. Keep
        // the two heartbeat grammars disjoint, including at length zero.
        let m = match r.get::<Message>("message") {
            Ok(Heartbeat { .. }) if self.pull => return Err("heartbeat without prefix_len".into()),
            Ok(m) => m,
            Err(_) if self.pull => match r.get::<Pull>("message")? {
                Pull::Heartbeat { ballot, .. } => Heartbeat { ballot },
                Pull::Ask { ballot, slot } => {
                    let q = Question {
                        from: s.node,
                        ballot,
                        slot,
                    };
                    return self.ask(r.get("message_id")?, to, q, parent);
                }
            },
            Err(e) => return Err(e),
        };
        let (responding_to, backing) = match &m {
            Promise { .. } | Accepted { .. } | Nack { .. } => {
                let id = parent.get("message_id")?;
                (Some(id), self.backing(s.node, to, id, &m)?)
            }
            _ => {
                let c = self
                    .active
                    .get_mut(&s.node)
                    .ok_or("send without campaign")?;
                let support = c.send(&m)?;
                // Projection binds parent_input_id to this dispatch and
                // its message ID to the exact prior Send. Two identical
                // Chosens can be a broadcast and a reply in one tick.
                if let Chosen { ballot, slot, .. } = m {
                    let id = parent.get("message_id")?;
                    if let Some(q) = self.questions.remove(&id) {
                        if q.from != to
                            || q.ballot != ballot
                            || q.slot != slot
                            || slot.0 >= c.prefix_len() as u64
                        {
                            return Err("Chosen does not answer this Ask".into());
                        }
                    } else if Site::dispatch(parent)? != support {
                        return Err("Chosen neither broadcast nor reply".into());
                    }
                    (Some(id), support)
                } else {
                    (None, support)
                }
            }
        };
        self.packets.insert(
            r.get("message_id")?,
            Packet {
                send: s,
                to,
                message: m,
                responding_to,
                delivered: None,
                dropped: None,
                backing: Some(backing),
            },
        );
        Ok(())
    }

    fn hear(&mut self, s: Site, id: MessageId) -> Result<()> {
        if self.questions.contains_key(&id) {
            return Ok(());
        }
        self.packets.get_mut(&id).ok_or("no public Send")?.delivered = Some(s);
        let Some(c) = self.active.get_mut(&s.node) else {
            return Ok(());
        };
        let p = &self.packets[&id];
        match &p.message {
            Announce { ballot }
            | Heartbeat { ballot }
            | Prepare { ballot, .. }
            | Accept { ballot, .. } => {
                if *ballot > c.ballot {
                    self.active.remove(&s.node);
                }
                return Ok(());
            }
            Chosen { .. } => return Ok(()),
            _ => (),
        }
        let request = p.responding_to.ok_or("not a reply")?;
        let q = &self.packets[&request];
        // Old letters may arrive at a replacement. Never pool them
        // with the new campaign, even at the same address.
        if q.backing != Some(c.reservation) || q.send.life != s.life {
            return Ok(());
        }
        let vote = Vote {
            request,
            reply: id,
            request_send: q.send,
            reply_send: p.send,
            backing: p.backing.ok_or("no support")?,
            dispatch: s,
        };
        match &p.message {
            Promise { accepted, .. } => c.promise(vote, accepted),
            Accepted { slot, .. } => {
                let a = c.slots.get_mut(slot).ok_or("no proposal")?;
                if a.heard.len() < QUORUM {
                    a.heard.entry(p.send.node).or_insert(vote);
                }
            }
            Nack { .. } => {
                self.active.remove(&s.node);
            }
            _ => return Err("unexpected reply".into()),
        }
        Ok(())
    }

    // Check even a refused claim. A closing Accepted can teach its
    // proposer directly. Otherwise require a delivered, backed Chosen.
    fn claim(&self, r: &Event, parent: &Event) -> Result<()> {
        let s = Site::dispatch(parent)?;
        let slot = r.get("slot")?;
        let value = &r.fields["entry"];
        let p = self
            .packets
            .get(&parent.get("message_id")?)
            .filter(|p| p.delivered == Some(s))
            .ok_or("claim without evidence")?;
        let supported = match &p.message {
            Chosen {
                slot: i, value: x, ..
            } => *i == slot && x == value,
            Accepted { .. } => self
                .active
                .get(&s.node)
                .is_some_and(|c| c.authority(slot, value) == Ok(s)),
            _ => false,
        };
        if !supported {
            return Err("claim without decision evidence".into());
        }
        Ok(())
    }

    fn step(&mut self, r: &Event, t: &Tape, members: &[NodeId]) -> Result<()> {
        match r.what.as_str() {
            "crash" => {
                self.active.remove(&r.get("node")?);
            }
            "dispatch"
                if r.why == "message"
                    && members.contains(&r.get("from")?)
                    && members.contains(&r.get("to")?) =>
            {
                self.hear(Site::dispatch(r)?, r.get("message_id")?)?
            }
            "result" if r.fields["outcome"] == "fulfilled" || r.why == "commit" => {
                let s = Site::result(r)?;
                if !members.contains(&s.node) {
                    return Ok(());
                }
                let parent = &t.rows[t.projection.input_lines[&s.input] - 1];
                match r.why.as_str() {
                    "save" => match r.get("record")? {
                        DeskSave::Protocol(record) => self.save(s, record, parent)?,
                        DeskSave::Published { slot } => {
                            let next = self.published.entry(s.node).or_default();
                            if slot.0 != *next {
                                return Err("noncontiguous publication".into());
                            }
                            *next += 1;
                        }
                    },
                    "send" if members.contains(&r.get("to")?) => {
                        self.send(r, s, r.get("to")?, parent)?
                    }
                    "send" if r.fields["message"].get("type").is_some() => {
                        return Err("protocol Send outside the desks".into());
                    }
                    "commit" => self.claim(r, parent)?,
                    _ => (),
                }
            }
            _ => (),
        }
        Ok(())
    }
}

/// Read a projected tape of three colocated Multi-Paxos ticket desks.
/// Check the authority for each protocol Send and Commit in row order.
/// To freeze a target at a cut, pass just the tape through that cut.
pub fn read(t: &Tape) -> Result<Desks> {
    let h = t.projection.header.as_ref().ok_or("missing header")?;
    // Fix roles, membership and slot origin, not the roads or office.
    let mut expected = cases::header("P.cold.0000")?;
    let desks: Vec<_> = h
        .nodes
        .iter()
        .filter(|n| n.algorithm == crate::tickets::DESK)
        .collect();
    let pull = desks
        .first()
        .is_some_and(|d| d.config["protocol"]["algorithm"] == cases::PULL);
    if pull {
        for spec in &mut expected.nodes {
            spec.algorithm = cases::PULL.into();
        }
    }
    if h.schema != expected.schema
        || h.acceptors != expected.acceptors
        || desks.len() != expected.nodes.len()
        || !expected.nodes.iter().all(|p| {
            desks
                .iter()
                .any(|d| d.node == p.node && d.config["protocol"] == json!(p))
        })
    {
        return Err("not three colocated Multi-Paxos desks".into());
    }
    let mut reader = Reader {
        pull,
        ..Reader::default()
    };
    for r in &t.rows {
        reader
            .step(r, t, &h.acceptors)
            .map_err(|e| format!("line {}: {e}", r.seq + 1))?;
    }
    Ok(Desks {
        active: reader.active,
    })
}
