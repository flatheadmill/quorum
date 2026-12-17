//! Derive duties from witnessed causes. Ordered answer checks are independent
//! of the inhabitant, including the single-registration minimum and ties.
use super::*;
use Message::*;

struct Audit<'a> {
    s: Site,
    now: u64,
    c: &'a Config,
    d: &'a Durable,
    l: &'a mut Life,
    f: &'a mut Facts,
    a: Answer,
}
fn plus(now: u64, delta: u64) -> Result<u64> {
    now.checked_add(delta)
        .ok_or_else(|| "local time overflow".into())
}
pub(super) fn derive(
    r: &Event,
    s: Site,
    c: &Config,
    d: &Durable,
    l: &mut Life,
    f: &mut Facts,
) -> Result<Answer> {
    let now = r.get("observed_at")?;
    let mut x = Audit {
        s,
        now,
        c,
        d,
        l,
        f,
        a: Answer::default(),
    };
    match r.why.as_str() {
        "start" => {
            x.l.seen = d
                .promise
                .into_iter()
                .chain(d.reserved)
                .map(|p| p.0)
                .chain(d.suffix.values().map(|v| v.0.ballot))
                .max();
            if c.proposers.contains(&s.node) {
                x.anchor()?;
            }
        }
        "wake" => {
            if x.l.published.take().is_none_or(|t| t > now) {
                return Err("Wake lacks due publication".into());
            }
            x.service()?;
        }
        "client" => {
            let Propose { value } = r.get("message")? else {
                return Err("not a Propose".into());
            };
            if x.l.idle.is_none() && x.l.campaign.is_none() && !x.l.exhausted {
                return Err("unsupported client role".into());
            }
            let occurrence = Occurrence { client: s, value };
            x.f.clients.push(occurrence.clone());
            x.l.queue.push_back(occurrence);
            if let Some(i) = x.l.epoch {
                x.fresh(x.f.epochs[i].ballot)?;
            }
        }
        "message" => {
            let id = r.get("message_id")?;
            x.a.packet = Some(id);
            let p = x.f.packets.get_mut(&id).ok_or("message without Send")?;
            if p.delivered.replace(s).is_some()
                || p.to != s.node
                || p.send.node != r.get("from")?
                || p.message != r.get("message")?
            {
                return Err("invalid or reused envelope".into());
            }
            let packet = p.clone();
            x.receipt(id, packet)?;
        }
        _ => return Err("unknown timed dispatch".into()),
    }
    let l = &x.l;
    let earliest = [l.idle, l.p1, l.p2, l.heartbeat]
        .into_iter()
        .flatten()
        .min();
    if earliest.is_some_and(|t| t <= now) {
        if l.published.is_none_or(|t| t > now) {
            return Err("due duty without surviving Wake".into());
        }
    } else if earliest != l.published {
        x.a.schedule = Some(earliest);
    }
    x.f.publications.push(
        json!({"dispatch":s,"cause":r.why,"observed":now,"watermark":l.seen,"grace":l.grace,
        "acquire":l.idle,"p1":l.p1,"p2":l.p2,"heartbeat":l.heartbeat,"surviving":l.published,
        "expected":x.a.schedule.map(|d|json!({"deadline":d}))}),
    );
    Ok(x.a)
}

impl Audit<'_> {
    fn anchor(&mut self) -> Result<()> {
        let rank = self
            .c
            .proposers
            .iter()
            .position(|&p| p == self.s.node)
            .ok_or("no proposer rank")?;
        self.l.idle = Some(plus(self.now, 9 + 11 * rank as u64)?);
        Ok(())
    }
    fn testify(&mut self, m: Message) {
        for &p in &self.c.proposers {
            if p != self.s.node {
                self.a.send(p, &m);
            }
        }
    }
    fn prepare(&mut self, b: Ballot) {
        for &p in &self.c.acceptors {
            if !self.l.polls.contains_key(&p) {
                self.a.send(
                    p,
                    &Prepare {
                        ballot: b,
                        from_slot: self.c.from_slot,
                    },
                );
            }
        }
    }
    fn service(&mut self) -> Result<()> {
        let due = |t: Option<u64>| t.is_some_and(|at| at <= self.now);
        if due(self.l.idle) {
            self.l.idle = None;
            let mut round = self.c.initial_round;
            for floor in [self.l.seen, self.d.reserved.map(|p| p.0)]
                .into_iter()
                .flatten()
            {
                round = round.max(floor.0);
                if Ballot(round, self.s.node) <= floor {
                    let Some(next) = round.checked_add(1) else {
                        self.l.exhausted = true;
                        return Ok(());
                    };
                    round = next;
                }
            }
            let b = Ballot(round, self.s.node);
            self.a.save(Record::CampaignReserved { ballot: b });
            self.testify(Announce { ballot: b });
            self.prepare(b);
            self.l.p1 = Some(plus(self.now, 8)?);
            return Ok(());
        }
        let (b, _) = self.l.campaign.ok_or("unattributed Wake")?;
        if due(self.l.p1) {
            self.f.retries.push(self.s);
            self.prepare(b);
            self.l.p1 = Some(plus(self.now, 8)?);
            return Ok(());
        }
        if due(self.l.p2) {
            self.f.retries.push(self.s);
            for p in self
                .f
                .proposals
                .iter()
                .filter(|p| p.ballot == b && p.learned.is_none())
            {
                for &n in &self.c.acceptors {
                    if !p.votes.contains_key(&n) {
                        self.a.send(
                            n,
                            &Accept {
                                ballot: b,
                                slot: p.slot,
                                value: p.origin.value.clone(),
                            },
                        );
                    }
                }
            }
            self.l.p2 = Some(plus(self.now, 8)?);
        }
        if due(self.l.heartbeat) {
            self.testify(Heartbeat { ballot: b });
            self.l.heartbeat = Some(plus(self.now, 4)?);
        }
        Ok(())
    }
    fn issue(
        &mut self,
        b: Ballot,
        slot: Slot,
        origin: Occurrence,
        adopted_from: Option<Site>,
    ) -> Result<()> {
        if self.f.find(b, slot).is_ok() {
            return Err("reallocated proposal slot".into());
        }
        for &n in &self.c.acceptors {
            self.a.send(
                n,
                &Accept {
                    ballot: b,
                    slot,
                    value: origin.value.clone(),
                },
            );
        }
        self.f.proposals.push(Proposal {
            ballot: b,
            slot,
            origin,
            issued: self.s,
            adopted_from,
            sends: vec![],
            supports: vec![],
            votes: BTreeMap::new(),
            learned: None,
        });
        if self.l.p2.is_none() {
            self.l.p2 = Some(plus(self.now, 8)?);
        }
        Ok(())
    }
    fn fresh(&mut self, b: Ballot) -> Result<()> {
        // Separate high-water for allocations in this life, not for inherited
        // slots from an obsolete campaign. Never look up a client by value.
        let mut high = self
            .f
            .proposals
            .iter()
            .filter(|p| p.ballot == b)
            .map(|p| p.slot)
            .max()
            .max(self.l.allocated);
        while !self.l.queue.is_empty() {
            let slot = match high {
                None => self.c.from_slot,
                Some(s) => match s.0.checked_add(1) {
                    Some(n) => Slot(n),
                    None => break,
                },
            };
            let origin = self.l.queue.pop_front().unwrap();
            self.issue(b, slot, origin, None)?;
            self.l.allocated = Some(slot);
            high = Some(slot);
        }
        Ok(())
    }
    fn ready(&mut self, b: Ballot, reservation: Site) -> Result<()> {
        let mut selected = BTreeMap::new();
        let mut quorum = Vec::new();
        for (vote, entries) in self.l.polls.values() {
            quorum.push(vote.clone());
            for report in entries {
                // Every report was checked against the acceptor's fulfilled
                // suffix when sent, not against its state at delivery.
                let key = selected.entry(report.slot).or_insert(report.ballot);
                *key = (*key).max(report.ballot);
            }
        }
        self.l.epoch = Some(self.f.epochs.len());
        self.f.epochs.push(Epoch {
            ballot: b,
            reservation,
            ready: self.s,
            quorum,
            beats: vec![],
            blocking: None,
            preemption: None,
            death: None,
        });
        self.f.capacity(self.c.acceptors.len());
        self.l.p1 = None;
        self.l.heartbeat = Some(plus(self.now, 4)?);
        self.testify(Heartbeat { ballot: b });
        for (slot, old) in selected {
            let p = &self.f.proposals[self.f.find(old, slot)?];
            let source = p
                .supports
                .iter()
                .find(|s| {
                    self.l.polls.get(&s.node).is_some_and(|(v, items)| {
                        v.reply_send.line > s.line
                            && items.iter().any(|x| x.slot == slot && x.ballot == old)
                    })
                })
                .copied()
                .ok_or("adoption has no reported acceptance")?;
            self.issue(b, slot, p.origin.clone(), Some(source))?;
        }
        self.fresh(b)
    }
    fn observe(&mut self, b: Ballot, contact: bool, qualifying: bool) -> Result<()> {
        let l = &mut self.l;
        l.seen = l.seen.max(Some(b));
        if !qualifying {
            return Ok(());
        }
        let displaced = l.campaign.is_some_and(|(old, _)| old < b);
        if displaced {
            self.f.preemptions.push(self.s);
            if let Some(i) = l.epoch.take() {
                self.f.epochs[i].preemption = Some(self.s);
            }
            l.campaign = None;
            l.polls.clear();
            l.p1 = None;
            l.p2 = None;
            l.heartbeat = None;
        }
        // In the diagnostic dialect a witnessed displacement creates a
        // one-tick obligation. Idle testimony still raises the watermark
        // above, but only checked contact can replace the acquisition arm.
        if self.c.immediate {
            if displaced {
                l.idle = Some(plus(self.now, 1)?);
            } else if contact && l.idle.is_some() && l.seen == Some(b) {
                self.anchor()?;
            }
            return Ok(());
        }
        let first = l.grace.is_none_or(|g| g < b);
        let eligible = l.seen == Some(b) && (displaced || (l.idle.is_some() && (first || contact)));
        if eligible {
            l.grace = Some(b);
        }
        if eligible || displaced {
            self.anchor()?;
        }
        Ok(())
    }
    fn poll(&mut self, b: Ballot, accept: Option<(Slot, Value)>) -> Result<()> {
        if let Some((floor, _)) = self.d.promise
            && floor > b
        {
            self.a.send(
                b.1,
                &Nack {
                    rejected_ballot: b,
                    promised_ballot: floor,
                },
            );
            return Ok(());
        }
        let from_slot = self.c.from_slot;
        if self.d.promise.map(|p| p.0) != Some(b) {
            self.a.save(Record::Promised {
                ballot: b,
                from_slot,
            });
        }
        if let Some((slot, value)) = accept {
            if let Some((r, _)) = self.d.suffix.get(&slot)
                && r.ballot == b
            {
                if r.value != value {
                    return Err("conflicting immutable proposal".into());
                }
            } else {
                self.a.save(Record::Accepted {
                    slot,
                    ballot: b,
                    value: value.clone(),
                });
            }
            self.a.send(
                b.1,
                &Accepted {
                    slot,
                    ballot: b,
                    value,
                },
            );
        } else {
            let accepted = self.d.suffix.values().map(|p| p.0.clone()).collect();
            self.a.send(
                b.1,
                &Promise {
                    ballot: b,
                    from_slot,
                    accepted,
                },
            );
        }
        Ok(())
    }
    fn learn(&mut self, i: usize) {
        let p = &self.f.proposals[i];
        if self.l.learned.insert(p.slot) {
            self.a.learning = Some(i);
            self.a.effects.push_back(Desire::Commit {
                slot: p.slot,
                entry: p.origin.value.clone(),
            });
        }
    }
    fn receipt(&mut self, id: MessageId, p: Packet) -> Result<()> {
        let from = p.send.node;
        let active = self.l.campaign;
        match &p.message {
            Announce { ballot }
            | Heartbeat { ballot }
            | Prepare { ballot, .. }
            | Accept { ballot, .. } => {
                if ballot.1 != from || !self.c.proposers.contains(&from) {
                    return Err("wrong owner".into());
                }
                if from != self.s.node {
                    self.observe(*ballot, matches!(p.message, Heartbeat { .. }), true)?;
                }
                match p.message {
                    Prepare { ballot, .. } => self.poll(ballot, None)?,
                    Accept {
                        ballot,
                        slot,
                        value,
                    } => self.poll(ballot, Some((slot, value)))?,
                    _ => (),
                }
            }
            Chosen { ballot, slot, .. } => self.learn(self.f.find(*ballot, *slot)?),
            Propose { .. } => return Err("client payload on wire".into()),
            _ => {
                let request = p.responding_to.ok_or("unsourced reply")?;
                let q = self.f.packets.get(&request).ok_or("absent request")?;
                let b = match q.message {
                    Prepare { ballot, .. } | Accept { ballot, .. } => ballot,
                    _ => return Err("not P1/P2".into()),
                };
                if !self.c.acceptors.contains(&from)
                    || q.to != from
                    || b.1 != self.s.node
                    || !q
                        .delivered
                        .is_some_and(|at| at.input == p.send.input && at.life == p.send.life)
                {
                    return Err("bad reply ancestry".into());
                }
                let vote = Vote {
                    request,
                    reply: id,
                    request_send: q.send,
                    reply_send: p.send,
                    backing: p.backing.ok_or("no durable vote")?,
                    dispatch: self.s,
                };
                let current = active
                    .is_some_and(|(a, r)| a == b && Some(r) == q.backing && r.life == self.s.life);
                match p.message {
                    Nack {
                        promised_ballot, ..
                    } => self.observe(promised_ballot, false, current)?,
                    Promise { accepted, .. } if current && self.l.epoch.is_none() => {
                        self.l.polls.entry(from).or_insert((vote, accepted));
                        if self.l.polls.len() > self.c.acceptors.len() / 2 {
                            self.ready(b, active.unwrap().1)?;
                        }
                    }
                    Accepted { slot, value, .. } if current && self.l.epoch.is_some() => {
                        let i = self.f.find(b, slot)?;
                        let prop = &mut self.f.proposals[i];
                        if prop.learned.is_none() {
                            prop.votes.entry(from).or_insert(vote);
                            if prop.votes.len() > self.c.acceptors.len() / 2 {
                                prop.learned = Some(self.s);
                                self.learn(i);
                                for &n in &self.c.learners {
                                    self.a.send(
                                        n,
                                        &Chosen {
                                            slot,
                                            ballot: b,
                                            value: value.clone(),
                                        },
                                    );
                                }
                                if !self
                                    .f
                                    .proposals
                                    .iter()
                                    .any(|p| p.ballot == b && p.learned.is_none())
                                {
                                    self.l.p2 = None;
                                }
                            }
                        }
                    }
                    _ => (),
                }
            }
        }
        Ok(())
    }
}
