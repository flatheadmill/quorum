use super::wire::{Ballot, Config, Message, Message::*, Pull, Record, Report};
use crate::{
    Context, NodeId, Result, Slot,
    duties::Publication,
    time::{Event, Input, LocalTime, Node, Schedule},
};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

fn later(now: LocalTime, delta: u64) -> LocalTime {
    LocalTime(now.0.checked_add(delta).expect("local deadline overflow"))
}
fn broadcast(ctx: &mut Context, peers: &[NodeId], message: Message) {
    for &p in peers {
        ctx.send(p, &message);
    }
}
fn testify(ctx: &mut Context, peers: &[NodeId], message: Message) {
    for &p in peers {
        if p != ctx.node_id {
            ctx.send(p, &message);
        }
    }
}

#[derive(Default)]
struct Acceptor {
    promised: Option<Ballot>,
    suffix: BTreeMap<Slot, Report>,
}
impl Acceptor {
    fn request(
        &mut self,
        ctx: &mut Context,
        b: Ballot,
        from_slot: Slot,
        write: Option<(Slot, Value)>,
    ) {
        if let Some(higher) = self.promised.filter(|&old| old > b) {
            ctx.send(
                b.1,
                Nack {
                    rejected_ballot: b,
                    promised_ballot: higher,
                },
            );
            return;
        }
        if self.promised != Some(b) {
            ctx.save(Record::Promised {
                ballot: b,
                from_slot,
            });
            self.promised = Some(b);
        }
        if let Some((slot, value)) = write {
            if let Some(old) = self.suffix.get(&slot).filter(|x| x.ballot == b) {
                assert_eq!(old.value, value, "conflicting Accept");
            } else {
                ctx.save(Record::Accepted {
                    ballot: b,
                    slot,
                    value: value.clone(),
                });
                self.suffix.insert(
                    slot,
                    Report {
                        slot,
                        ballot: b,
                        value: value.clone(),
                    },
                );
            }
            ctx.send(
                b.1,
                Accepted {
                    ballot: b,
                    slot,
                    value,
                },
            );
        } else {
            ctx.send(
                b.1,
                Promise {
                    ballot: b,
                    from_slot,
                    accepted: self.suffix.values().cloned().collect(),
                },
            );
        }
    }
}

struct Pending {
    value: Value,
    votes: BTreeSet<NodeId>,
}

// The next slot to allocate may be beyond a hole. Advertise only
// the prefix for which this campaign has heard matching majorities.
#[derive(Default)]
struct Decisions {
    len: u64,
    beyond: BTreeSet<Slot>,
}
impl Decisions {
    fn add(&mut self, slot: Slot) {
        self.beyond.insert(slot);
        while self.beyond.remove(&Slot(self.len)) {
            self.len = self.len.checked_add(1).expect("decision prefix exhausted");
        }
    }
}

fn pulse(ctx: &mut Context, peers: &[NodeId], ballot: Ballot, decisions: Option<&Decisions>) {
    if let Some(d) = decisions {
        for &peer in peers {
            if peer != ctx.node_id {
                ctx.send(
                    peer,
                    Pull::Heartbeat {
                        ballot,
                        prefix_len: d.len,
                    },
                );
            }
        }
    } else {
        testify(ctx, peers, Heartbeat { ballot });
    }
}

enum Phase {
    Dormant,   // before Start or not a proposer
    Exhausted, // still queues clients, but has no successor
    Idle(LocalTime),
    Campaign {
        ballot: Ballot,
        retry: LocalTime,
        peers: BTreeSet<NodeId>,
        reports: BTreeMap<(Slot, Ballot), Value>,
    },
    Ready {
        ballot: Ballot,
        heartbeat: LocalTime,
        retry: Option<LocalTime>,
        next: Option<Slot>,
        pending: BTreeMap<Slot, Pending>,
        decisions: Option<Decisions>,
    },
}
impl Phase {
    fn active(&self) -> Option<Ballot> {
        match self {
            Self::Campaign { ballot, .. } | Self::Ready { ballot, .. } => Some(*ballot),
            _ => None,
        }
    }
    fn duties(&self) -> [Option<LocalTime>; 2] {
        match self {
            Self::Dormant | Self::Exhausted => [None, None],
            Self::Idle(t) | Self::Campaign { retry: t, .. } => [Some(*t), None],
            Self::Ready {
                heartbeat, retry, ..
            } => [Some(*heartbeat), *retry],
        }
    }
}

pub(super) struct Paxos {
    id: NodeId,
    cfg: Config,
    acceptor: Acceptor,
    learned: BTreeMap<Slot, Value>,
    // A recovered page saves a question. It never authorizes an answer.
    pub(super) first_missing: Option<Slot>,
    phase: Phase,
    issued: Option<u64>,
    seen: Option<Ballot>,
    grace: Option<Ballot>,
    waiting: VecDeque<Value>,
    allocated: Option<Slot>,
    publication: Publication,
}

impl Paxos {
    pub(super) fn restore(id: NodeId, cfg: Config, records: &[Value]) -> Result<Self> {
        let mut a = Acceptor::default();
        let mut seen = None;
        let mut issued = None;
        for row in records {
            let b = match Record::deserialize(row).map_err(|e| e.to_string())? {
                Record::CampaignReserved { ballot: b }
                    if b.1 == id && Some(b) > seen && b.0 < u64::MAX =>
                {
                    issued = Some(b.0);
                    b
                }
                Record::Promised {
                    ballot: b,
                    from_slot,
                } if cfg.acceptors.contains(&id)
                    && from_slot == cfg.from_slot
                    && Some(b) > a.promised =>
                {
                    a.promised = Some(b);
                    b
                }
                Record::Accepted {
                    slot,
                    ballot: b,
                    value,
                } if slot >= cfg.from_slot
                    && a.promised == Some(b)
                    && a.suffix.get(&slot).is_none_or(|v| v.ballot < b) =>
                {
                    a.suffix.insert(
                        slot,
                        Report {
                            slot,
                            ballot: b,
                            value,
                        },
                    );
                    b
                }
                _ => return Err("invalid or exhausted timed Paxos history".into()),
            };
            if b.0 < cfg.initial_round || !cfg.proposers.contains(&b.1) {
                return Err("invalid recorded ballot".into());
            }
            seen = seen.max(Some(b));
        }
        Ok(Self {
            id,
            cfg,
            acceptor: a,
            seen,
            issued,
            phase: Phase::Dormant,
            grace: None,
            waiting: VecDeque::new(),
            allocated: None,
            learned: BTreeMap::new(),
            first_missing: None,
            publication: Publication::default(),
        })
    }

    fn idle(&mut self, now: LocalTime) {
        if let Ok(rank) = self.cfg.proposers.binary_search(&self.id) {
            self.phase = Phase::Idle(later(now, 9 + 11 * rank as u64));
        }
    }
    fn evidence(&mut self, now: LocalTime, b: Ballot, ready: bool) {
        let active = self.phase.active();
        self.seen = self.seen.max(Some(b));
        let top = self.seen == Some(b);
        let preempt = active.is_some_and(|old| b > old);
        if preempt && self.cfg.immediate {
            self.phase = Phase::Idle(later(now, 1));
            return;
        }
        let grant = !self.cfg.immediate && self.grace < Some(b);
        if preempt || (matches!(self.phase, Phase::Idle(_)) && top && (ready || grant)) {
            // Dropping the old phase discards allocated attempts, not the
            // unallocated FIFO nor this life's high-water.
            self.idle(now);
            if top && !self.cfg.immediate {
                self.grace = Some(b);
            }
        }
    }
    fn successor(&self) -> Option<Ballot> {
        let mut r = self.cfg.initial_round;
        if let Some(i) = self.issued {
            r = r.max(i.checked_add(1)?);
        }
        if let Some(Ballot(w, owner)) = self.seen {
            r = r.max(w.checked_add(u64::from(owner >= self.id))?);
        }
        Some(Ballot(r, self.id))
    }
    fn wake(&mut self, ctx: &mut Context, now: LocalTime) {
        let c = &self.cfg;
        match &mut self.phase {
            Phase::Idle(t) if *t <= now => {
                let Some(ballot) = self.successor() else {
                    self.phase = Phase::Exhausted;
                    return;
                };
                self.issued = Some(ballot.0);
                self.seen = Some(ballot);
                ctx.save(Record::CampaignReserved { ballot });
                testify(ctx, &c.proposers, Announce { ballot });
                broadcast(
                    ctx,
                    &c.acceptors,
                    Prepare {
                        ballot,
                        from_slot: c.from_slot,
                    },
                );
                self.phase = Phase::Campaign {
                    ballot,
                    retry: later(now, 8),
                    peers: BTreeSet::new(),
                    reports: BTreeMap::new(),
                };
            }
            Phase::Campaign {
                ballot,
                retry,
                peers,
                ..
            } if *retry <= now => {
                for &p in &c.acceptors {
                    if !peers.contains(&p) {
                        ctx.send(
                            p,
                            Prepare {
                                ballot: *ballot,
                                from_slot: c.from_slot,
                            },
                        );
                    }
                }
                *retry = later(now, 8);
            }
            Phase::Ready {
                ballot,
                heartbeat,
                decisions,
                retry,
                pending,
                ..
            } => {
                if retry.is_some_and(|t| t <= now) {
                    for (&slot, attempt) in pending {
                        for &p in &c.acceptors {
                            if !attempt.votes.contains(&p) {
                                ctx.send(
                                    p,
                                    Accept {
                                        ballot: *ballot,
                                        slot,
                                        value: attempt.value.clone(),
                                    },
                                );
                            }
                        }
                    }
                    *retry = Some(later(now, 8));
                }
                if *heartbeat <= now {
                    pulse(ctx, &c.proposers, *ballot, decisions.as_ref());
                    *heartbeat = later(now, 4);
                }
            }
            _ => (),
        }
    }

    fn issue(&mut self, ctx: &mut Context, now: LocalTime, slot: Slot, value: Value) {
        let Phase::Ready {
            ballot,
            retry,
            pending,
            ..
        } = &mut self.phase
        else {
            unreachable!()
        };
        broadcast(
            ctx,
            &self.cfg.acceptors,
            Accept {
                ballot: *ballot,
                slot,
                value: value.clone(),
            },
        );
        assert!(
            pending
                .insert(
                    slot,
                    Pending {
                        value,
                        votes: BTreeSet::new()
                    }
                )
                .is_none()
        );
        retry.get_or_insert_with(|| later(now, 8));
    }
    fn allocate(&mut self, ctx: &mut Context, now: LocalTime) {
        while let Phase::Ready { next, .. } = &mut self.phase {
            let Some(slot) = *next else { break };
            let Some(value) = self.waiting.pop_front() else {
                break;
            };
            self.allocated = Some(slot);
            *next = slot.0.checked_add(1).map(Slot);
            self.issue(ctx, now, slot, value);
        }
    }

    fn promise(
        &mut self,
        ctx: &mut Context,
        now: LocalTime,
        from: NodeId,
        b: Ballot,
        list: Vec<Report>,
    ) {
        let Phase::Campaign {
            ballot,
            peers,
            reports,
            ..
        } = &mut self.phase
        else {
            return;
        };
        if *ballot != b
            || peers.contains(&from)
            || !list.windows(2).all(|p| p[0].slot < p[1].slot)
            || list.iter().any(|x| {
                x.slot < self.cfg.from_slot
                    || x.ballot > b
                    || x.ballot.0 < self.cfg.initial_round
                    || !self.cfg.proposers.contains(&x.ballot.1)
                    || reports
                        .get(&(x.slot, x.ballot))
                        .is_some_and(|v| v != &x.value)
            })
        {
            return;
        }
        for x in list {
            reports.insert((x.slot, x.ballot), x.value);
        }
        peers.insert(from);
        if peers.len() * 2 <= self.cfg.acceptors.len() {
            return;
        }
        let mut adopted = BTreeMap::new();
        for ((slot, _), value) in std::mem::take(reports) {
            adopted.insert(slot, value);
        }
        let high = self.allocated.max(adopted.keys().next_back().copied());
        let next = match high {
            Some(s) => s.0.checked_add(1).map(Slot),
            None => Some(self.cfg.from_slot),
        };
        let decisions = self.first_missing.map(|_| Decisions::default());
        pulse(ctx, &self.cfg.proposers, b, decisions.as_ref());
        self.phase = Phase::Ready {
            decisions,
            ballot: b,
            heartbeat: later(now, 4),
            retry: None,
            next,
            pending: BTreeMap::new(),
        };
        for (slot, value) in adopted {
            self.issue(ctx, now, slot, value);
        }
        self.allocate(ctx, now);
    }
    fn learn(&mut self, ctx: &mut Context, slot: Slot, value: &Value) {
        if let Some(old) = self.learned.get(&slot) {
            assert_eq!(old, value);
        } else {
            self.learned.insert(slot, value.clone());
            ctx.commit(slot, value);
        }
    }
    fn pull(&mut self, ctx: &mut Context, now: LocalTime, from: NodeId, m: Pull) {
        match m {
            Pull::Heartbeat { ballot, prefix_len }
                if from != self.id
                    && from == ballot.1
                    && ballot.0 >= self.cfg.initial_round
                    && self.cfg.proposers.contains(&from) =>
            {
                self.evidence(now, ballot, true);
                let gap = self.first_missing.as_mut().expect("pull desk");
                while self.learned.contains_key(gap) {
                    gap.0 = gap.0.checked_add(1).expect("learner prefix exhausted");
                }
                // A lost question needs no timer of its own. The next
                // heartbeat will ask again if the gap is still there.
                if gap.0 < prefix_len {
                    ctx.send(from, Pull::Ask { ballot, slot: *gap });
                }
            }
            Pull::Ask { ballot, slot } if from != self.id && self.cfg.learners.contains(&from) => {
                if let Phase::Ready {
                    ballot: active,
                    decisions: Some(d),
                    ..
                } = &self.phase
                    && *active == ballot
                    && slot.0 < d.len
                {
                    ctx.send(
                        from,
                        Chosen {
                            ballot,
                            slot,
                            value: self.learned[&slot].clone(),
                        },
                    );
                }
            }
            _ => (),
        }
    }

    fn peer(&mut self, ctx: &mut Context, now: LocalTime, from: NodeId, m: Message) {
        let suffix = self.cfg.from_slot;
        let valid = |b: Ballot| b.0 >= self.cfg.initial_round && self.cfg.proposers.contains(&b.1);
        let owns = |b: Ballot| b.1 == from && valid(b);
        let voting = self.cfg.acceptors.contains(&self.id);
        let voter = self.cfg.acceptors.contains(&from);
        match m {
            Announce { ballot } | Heartbeat { ballot } if from != self.id && owns(ballot) => {
                self.evidence(now, ballot, matches!(m, Heartbeat { .. }))
            }
            Prepare { ballot, from_slot } if voting && owns(ballot) && from_slot == suffix => {
                if from != self.id {
                    self.evidence(now, ballot, false);
                }
                self.acceptor.request(ctx, ballot, suffix, None);
            }
            Accept {
                ballot,
                slot,
                value,
            } if voting && owns(ballot) && slot >= suffix => {
                if from != self.id {
                    self.evidence(now, ballot, false);
                }
                self.acceptor
                    .request(ctx, ballot, suffix, Some((slot, value)));
            }
            Nack {
                rejected_ballot: r,
                promised_ballot: b,
            } if voter && r.1 == self.id && valid(r) && valid(b) && b > r => {
                if self.phase.active() == Some(r) {
                    self.evidence(now, b, false);
                } else {
                    self.seen = self.seen.max(Some(b));
                }
            }
            Promise {
                ballot,
                from_slot,
                accepted,
            } if voter && from_slot == suffix => self.promise(ctx, now, from, ballot, accepted),
            Accepted {
                ballot,
                slot,
                value,
            } if voter => {
                if let Phase::Ready {
                    ballot: active,
                    decisions,
                    pending,
                    retry,
                    ..
                } = &mut self.phase
                    && ballot == *active
                    && let Some(p) = pending.get_mut(&slot)
                    && p.value == value
                    && p.votes.insert(from)
                    && p.votes.len() * 2 > self.cfg.acceptors.len()
                {
                    pending.remove(&slot);
                    if pending.is_empty() {
                        *retry = None;
                    }
                    // A different ballot may have taught us the value already.
                    if let Some(d) = decisions {
                        d.add(slot);
                    }
                    self.learn(ctx, slot, &value);
                    broadcast(
                        ctx,
                        &self.cfg.learners,
                        Chosen {
                            ballot,
                            slot,
                            value,
                        },
                    );
                }
            }
            Chosen {
                ballot,
                slot,
                value,
            } if owns(ballot) && self.cfg.learners.contains(&self.id) && slot >= suffix => {
                self.learn(ctx, slot, &value)
            }
            _ => (),
        }
    }
}

impl Node for Paxos {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let now = input.observed_at;
        match &input.event {
            Event::Start => self.idle(now),
            Event::Wake => self.wake(ctx, now),
            Event::Client(v) => {
                let Ok(Propose { value }) = Message::deserialize(v) else {
                    panic!("expected Propose")
                };
                assert!(
                    !matches!(self.phase, Phase::Dormant),
                    "unsupported client role"
                );
                self.waiting.push_back(value);
                self.allocate(ctx, now);
            }
            Event::Message { from, payload } => {
                if self.first_missing.is_some()
                    && let Ok(m) = Pull::deserialize(payload)
                {
                    self.pull(ctx, now, *from, m);
                } else if let Ok(m) = Message::deserialize(payload)
                    && !(self.first_missing.is_some() && matches!(m, Heartbeat { .. }))
                {
                    self.peer(ctx, now, *from, m);
                }
            }
        }
        self.publication
            .finish(input, self.phase.duties().into_iter().flatten())
    }
}
