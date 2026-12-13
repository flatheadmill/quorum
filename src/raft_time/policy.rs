use super::wire::{Entry, Message, Position, Record, Round};
use crate::duties::Publication;
use crate::time::{Event, Input, LocalTime, Node, Schedule};
use crate::{Context, NodeId, Result, Slot};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

const HEARTBEAT: u64 = 4;
const CONTACT: u64 = 8;

// A case selects one closed policy, never a collection of mutation flags.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Profile {
    Frozen,
    ResetOnly,
    OldReset,
    Equal,
    OwnDeadline,
    OmitHeartbeat,
    OmitNoop,
}
impl Profile {
    fn period(self, rank: usize) -> u64 {
        match self {
            Self::ResetOnly | Self::OldReset => [10, 30, 50][rank],
            Self::Equal => [16, 30, 30][rank],
            _ => 16 + 14 * rank as u64,
        }
    }
    fn advisory(self) -> bool {
        !matches!(self, Self::OldReset | Self::ResetOnly)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    Follower,
    Candidate,
    Leader,
}

struct Poll {
    round: Round,
    grants: BTreeSet<NodeId>,
}
#[derive(Default)]
struct Replica {
    next: usize,
    matched: usize,
} // prefix lengths, not indices

#[derive(Default)]
struct Durable {
    term: u64,
    vote: Option<NodeId>,
    log: Vec<(u64, Entry)>,
}
impl Durable {
    fn restore(members: &[NodeId], records: &[Value]) -> Result<Self> {
        let mut d = Self::default();
        for (i, raw) in records.iter().enumerate() {
            let rec = Record::deserialize(raw)
                .map_err(|e| format!("invalid timed Raft record {i}: {e}"))?;
            match rec {
                Record::CurrentTerm { term } if term > d.term => {
                    // A cut after just this Save already retires the old vote.
                    d.term = term;
                    d.vote = None;
                }
                Record::ClearedVote { term } if term == d.term && term != 0 && d.vote.is_none() => {
                }
                Record::VotedFor { term, voted_for }
                    if term == d.term
                        && term != 0
                        && members.contains(&voted_for)
                        && d.vote.is_none_or(|old| old == voted_for) =>
                {
                    d.vote = Some(voted_for);
                }
                Record::LogAppend { term, entry }
                    if term > 0
                        && term <= d.term
                        && term >= Position::of(&d.log).term
                        && d.log.len() < i64::MAX as usize =>
                {
                    d.log.push((term, entry))
                }
                Record::LogTruncate { len } if len < d.log.len() => d.log.truncate(len),
                _ => return Err(format!("inconsistent timed Raft record {i}")),
            }
        }
        Ok(d)
    }
}

pub(super) struct Raft {
    me: NodeId,
    peers: Vec<NodeId>,
    quorum: usize,
    profile: Profile,
    period: u64,
    d: Durable,
    role: Role,
    votes: BTreeSet<NodeId>,
    poll: Option<Poll>,
    contact: Option<LocalTime>,
    election: Option<LocalTime>,
    heartbeat: Option<LocalTime>,
    publication: Publication,
    replicas: BTreeMap<NodeId, Replica>,
    committed: usize,
}

fn after(now: LocalTime, delay: u64) -> Option<LocalTime> {
    now.0.checked_add(delay).map(LocalTime)
}

impl Raft {
    pub(super) fn restore(
        me: NodeId,
        members: &[NodeId],
        profile: Profile,
        records: &[Value],
    ) -> Result<Self> {
        if members.len() < 3
            || !members.windows(2).all(|p| p[0] < p[1])
            || members[0].0 < 0
            || (profile != Profile::Frozen && members.len() != 3)
        {
            return Err("invalid ranked Raft membership".into());
        }
        let rank = members
            .binary_search(&me)
            .map_err(|_| "node outside Raft membership")?;
        Ok(Self {
            me,
            peers: members.iter().copied().filter(|n| *n != me).collect(),
            quorum: members.len() / 2 + 1,
            profile,
            period: profile.period(rank),
            d: Durable::restore(members, records)?,
            role: Role::Follower,
            votes: BTreeSet::new(),
            poll: None,
            contact: None,
            election: None,
            heartbeat: None,
            publication: Publication::default(),
            replicas: BTreeMap::new(),
            committed: 0,
        })
    }

    fn follow(&mut self) {
        self.role = Role::Follower;
        self.votes.clear();
        self.poll = None;
        self.replicas.clear();
        self.heartbeat = None;
    }
    fn adopt(&mut self, ctx: &mut Context, now: LocalTime, term: u64) {
        self.d.term = term;
        self.d.vote = None;
        ctx.save(Record::CurrentTerm { term });
        ctx.save(Record::ClearedVote { term });
        self.follow();
        // Neither a higher term nor a vote creates recent leader contact.
        if self.election.is_none() || self.profile == Profile::OldReset {
            self.election = after(now, self.period);
        }
    }
    fn persist_vote(&mut self, ctx: &mut Context, candidate: NodeId, now: LocalTime) {
        self.d.vote = Some(candidate);
        ctx.save(Record::VotedFor {
            term: self.d.term,
            voted_for: candidate,
        });
        self.poll = None;
        self.election = after(now, self.period);
    }
    fn elect(&mut self, ctx: &mut Context, now: LocalTime, term: u64) {
        self.role = Role::Candidate;
        self.votes = BTreeSet::from([self.me]);
        self.d.term = term;
        ctx.save(Record::CurrentTerm { term });
        self.persist_vote(ctx, self.me, now);
        let last = Position::of(&self.d.log);
        for &peer in &self.peers {
            ctx.send(
                peer,
                Message::RequestVote {
                    term,
                    candidate: self.me,
                    last,
                },
            );
        }
    }
    fn wake(&mut self, ctx: &mut Context, input: &Input) {
        let now = input.observed_at;
        if self.heartbeat.is_some_and(|h| h <= now) {
            self.broadcast(ctx);
            self.heartbeat = if self.profile == Profile::OmitHeartbeat {
                None
            } else {
                after(now, HEARTBEAT)
            };
        }
        if self.election.is_none_or(|at| at > now) {
            return;
        }
        self.poll = None;
        let Some(prospective) = self.d.term.checked_add(1) else {
            self.election = None;
            return;
        };
        if !self.profile.advisory() {
            self.elect(ctx, now, prospective);
            return;
        }
        if self.profile == Profile::OwnDeadline {
            self.contact = None;
        }
        let round = Round {
            candidate: self.me,
            token: input.input_id,
            prospective,
            last: Position::of(&self.d.log),
        };
        self.poll = Some(Poll {
            round,
            grants: BTreeSet::from([self.me]),
        });
        self.election = after(now, self.period);
        for &peer in &self.peers {
            ctx.send(peer, Message::PreVote { round });
        }
    }
    fn sticky(&self, now: LocalTime) -> bool {
        if self.role == Role::Leader {
            return true;
        }
        let Some(a) = self.contact else {
            return false;
        };
        if self.profile == Profile::OwnDeadline {
            self.election.is_some_and(|d| now < d)
        } else {
            now.0
                .checked_sub(a.0)
                .is_some_and(|elapsed| elapsed < CONTACT)
        }
    }

    fn append(&mut self, ctx: &mut Context, term: u64, entry: Entry) {
        self.d.log.push((term, entry.clone()));
        ctx.save(Record::LogAppend { term, entry });
    }
    fn lead(&mut self, ctx: &mut Context, now: LocalTime) {
        self.role = Role::Leader;
        self.poll = None;
        self.election = None;
        self.votes.clear();
        let next = self.d.log.len();
        self.replicas = self
            .peers
            .iter()
            .map(|&n| (n, Replica { next, matched: 0 }))
            .collect();
        if self.profile != Profile::OmitNoop {
            self.append(ctx, self.d.term, Entry::Noop);
        }
        self.broadcast(ctx);
        self.heartbeat = after(now, HEARTBEAT);
    }
    fn replicate(&self, ctx: &mut Context, to: NodeId) {
        let next = self.replicas[&to].next;
        ctx.send(
            to,
            Message::AppendEntries {
                term: self.d.term,
                leader: self.me,
                prev: Position::of(&self.d.log[..next]),
                entries: self.d.log[next..].to_vec(),
                leader_commit: self.committed as i64 - 1,
            },
        );
    }
    fn broadcast(&self, ctx: &mut Context) {
        for &peer in &self.peers {
            self.replicate(ctx, peer);
        }
    }
    fn commit_through(&mut self, ctx: &mut Context, len: usize) {
        while self.committed < len {
            ctx.commit(Slot(self.committed as u64), &self.d.log[self.committed].1);
            self.committed += 1;
        }
    }
    fn merge(
        &mut self,
        ctx: &mut Context,
        prev: Position,
        entries: Vec<(u64, Entry)>,
        leader_commit: i64,
    ) -> Option<i64> {
        let first = (prev.index + 1) as usize;
        if first > self.d.log.len() || Position::of(&self.d.log[..first]) != prev {
            return None;
        }
        let end = first + entries.len();
        for (i, (term, value)) in (first..).zip(entries) {
            if let Some((old, v)) = self.d.log.get(i) {
                if *old == term {
                    if v != &value {
                        return None;
                    }
                    continue;
                }
                if i < self.committed {
                    return None;
                }
                self.d.log.truncate(i);
                ctx.save(Record::LogTruncate { len: i });
            }
            self.append(ctx, term, value);
        }
        self.commit_through(ctx, end.min((leader_commit + 1) as usize));
        Some(end as i64 - 1)
    }
    fn acknowledge(&mut self, ctx: &mut Context, from: NodeId, success: bool, index: i64) {
        let replica = self.replicas.get_mut(&from).expect("leader peer");
        if !success {
            replica.next = replica.next.saturating_sub(1);
            self.replicate(ctx, from);
            return;
        }
        let len = (index + 1) as usize;
        if len > self.d.log.len() {
            return;
        }
        replica.matched = replica.matched.max(len);
        replica.next = replica.matched;
        // The leader itself always matches its whole local log.
        for i in (self.committed..self.d.log.len()).rev() {
            if self.d.log[i].0 == self.d.term
                && 1 + self.replicas.values().filter(|p| p.matched > i).count() >= self.quorum
            {
                self.commit_through(ctx, i + 1);
                break;
            }
        }
    }
    fn message(&mut self, ctx: &mut Context, from: NodeId, now: LocalTime, msg: Message) {
        if !self.peers.contains(&from) || !msg.valid(from) {
            return;
        }
        if let Some(t) = msg.actual_term()
            && t > self.d.term
        {
            self.adopt(ctx, now, t);
        }
        let term = self.d.term;
        match msg {
            Message::PreVote { round } => {
                let granted = round.prospective > term
                    && round.last >= Position::of(&self.d.log)
                    && !self.sticky(now);
                ctx.send(
                    from,
                    Message::PreVoteResponse {
                        term,
                        voter: self.me,
                        round,
                        granted,
                    },
                );
            }
            Message::PreVoteResponse { round, granted, .. } => {
                if granted
                    && let Some(p) = &mut self.poll
                    && p.round == round
                    && Some(round.prospective) == term.checked_add(1)
                    && round.last == Position::of(&self.d.log)
                    && p.grants.insert(from)
                    && p.grants.len() >= self.quorum
                {
                    self.elect(ctx, now, round.prospective);
                }
            }
            Message::RequestVote {
                term: asked,
                candidate,
                last,
            } => {
                let granted = asked == term
                    && self.d.vote.is_none_or(|v| v == candidate)
                    && last >= Position::of(&self.d.log);
                if granted {
                    self.persist_vote(ctx, candidate, now);
                }
                ctx.send(
                    from,
                    Message::RequestVoteResponse {
                        term,
                        voter: self.me,
                        granted,
                    },
                );
            }
            Message::RequestVoteResponse {
                term: asked,
                granted,
                ..
            } => {
                if asked == term
                    && granted
                    && self.role == Role::Candidate
                    && self.votes.insert(from)
                    && self.votes.len() >= self.quorum
                {
                    self.lead(ctx, now);
                }
            }
            Message::AppendEntries {
                term: asked,
                prev,
                entries,
                leader_commit,
                ..
            } => {
                let mut matched = None;
                if asked == term {
                    self.follow();
                    self.contact = Some(now);
                    self.election = after(now, self.period);
                    matched = self.merge(ctx, prev, entries, leader_commit);
                }
                ctx.send(
                    from,
                    Message::AppendEntriesResponse {
                        term,
                        follower: self.me,
                        success: matched.is_some(),
                        match_index: matched.unwrap_or(-1),
                    },
                );
            }
            Message::AppendEntriesResponse {
                term: asked,
                success,
                match_index,
                ..
            } => {
                if self.role == Role::Leader && term == asked {
                    self.acknowledge(ctx, from, success, match_index);
                }
            }
        }
    }
}

impl Node for Raft {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let now = input.observed_at;
        match &input.event {
            Event::Start => self.election = after(now, self.period),
            Event::Wake => self.wake(ctx, input),
            Event::Client(v) if self.role == Role::Leader => {
                self.append(ctx, self.d.term, Entry::Command(v.clone()));
                self.broadcast(ctx);
            }
            Event::Client(_) => (),
            Event::Message { from, payload } => {
                if let Ok(msg) = Message::deserialize(payload) {
                    self.message(ctx, *from, now, msg);
                }
            }
        }
        self.publication
            .finish(input, self.election.into_iter().chain(self.heartbeat))
    }
}
