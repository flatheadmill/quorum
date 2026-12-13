//! Interpret only recorded inputs and fulfilled results. In particular a
//! response does not testify to its own ancestry or to a volatile role.
use super::super::{Window, fulfilled, history::*, line};
use crate::raft_time::{cases::Cell, policy::Profile, wire::*};
use crate::{Incarnation, InputId, MessageId, NodeId, Result, tape::Event};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default, Clone)]
pub(super) struct Durable {
    pub term: u64,
    term_line: u64,
    vote: Option<(NodeId, u64)>,
    pub log: Vec<Placement>,
}
impl Durable {
    fn tip(&self) -> Position {
        Position {
            term: self.log.last().map_or(0, |p| p.term),
            index: self.log.len() as i64 - 1,
        }
    }
}

#[derive(Serialize)]
pub(super) struct Transmission {
    pub owner: NodeId,
    pub life: Incarnation,
    pub at: u64,
    pub line: u64,
    pub round: Round,
    pub peers: BTreeMap<NodeId, u64>,
    pub grants: BTreeMap<NodeId, u64>,
}
#[derive(Default)]
pub(super) struct Facts {
    pub h: History,
    pub polls: Vec<Transmission>,
    pub ignored: Vec<u64>,
    pub support: BTreeMap<InputId, u64>,
    pub noops: BTreeMap<InputId, Placement>,
    pub contacts: BTreeMap<NodeId, (u64, u64, NodeId)>,
    pub at_horizon: BTreeMap<NodeId, Durable>,
    pub at_drain: BTreeMap<NodeId, Durable>,
    pub faults: Vec<Value>,
    pub backs: BTreeMap<u64, u64>,
}
struct Reader<'a> {
    cell: &'a Cell,
    fact: Facts,
    state: BTreeMap<NodeId, Durable>,
    inputs: BTreeMap<InputId, &'a Event>,
    messages: BTreeMap<MessageId, Message>,
    grants: BTreeMap<MessageId, (Incarnation, u64, Value)>,
    open: BTreeMap<NodeId, usize>,
    leaders: BTreeSet<NodeId>,
    contact: BTreeMap<NodeId, (u64, u64, NodeId)>,
    deadlines: BTreeMap<NodeId, u64>,
    committed: BTreeMap<NodeId, usize>,
}
pub(super) fn read(w: &Window, c: &Cell) -> Facts {
    let mut r = Reader {
        cell: c,
        fact: Facts::default(),
        state: w
            .case
            .members
            .iter()
            .map(|&n| (n, Durable::default()))
            .collect(),
        inputs: BTreeMap::new(),
        messages: BTreeMap::new(),
        grants: BTreeMap::new(),
        open: BTreeMap::new(),
        leaders: BTreeSet::new(),
        contact: BTreeMap::new(),
        deadlines: BTreeMap::new(),
        committed: BTreeMap::new(),
    };
    for row in w.outcome() {
        if row.when > c.t0 && r.fact.at_drain.is_empty() {
            r.fact.at_drain = r.state.clone();
            r.fact.contacts = r.contact.clone();
        }
        if let Err(reason) = r.apply(row) {
            r.fact
                .faults
                .push(json!({"line":line(row),"reason":reason}));
            break;
        }
    }
    r.fact.at_horizon = r.state;
    r.fact
}

impl<'a> Reader<'a> {
    fn apply(&mut self, r: &'a Event) -> Result<()> {
        match r.what.as_str() {
            "crash" => {
                let n = r.get("node")?;
                self.open.remove(&n);
                self.contact.remove(&n);
                self.leaders.remove(&n);
                self.committed.remove(&n);
                self.deadlines.remove(&n);
                for e in &mut self.fact.h.elections {
                    if e.owner == n {
                        e.lost.get_or_insert(line(r));
                    }
                }
            }
            "dispatch" => self.dispatch(r)?,
            "desire" if r.why == "send" => {
                Message::deserialize(&r.fields["message"]).map_err(|e| e.to_string())?;
            }
            "desire" if r.why == "save" => {
                Record::deserialize(&r.fields["record"]).map_err(|e| e.to_string())?;
            }
            _ if fulfilled(r, "schedule") => {
                let n = r.get("node")?;
                if let Some(at) = r.get::<Option<u64>>("deadline")? {
                    self.deadlines.insert(n, at);
                } else {
                    self.deadlines.remove(&n);
                }
            }
            _ if fulfilled(r, "save") => self.save(r)?,
            _ if fulfilled(r, "send") => self.send(r)?,
            _ if fulfilled(r, "commit") => self.commit(r)?,
            _ => (),
        }
        Ok(())
    }
    fn dispatch(&mut self, r: &'a Event) -> Result<()> {
        let id = r.get("input_id")?;
        self.inputs.insert(id, r);
        let n = r.get::<NodeId>("to")?;
        let life = r.get::<Incarnation>("incarnation")?;
        if r.why == "wake" {
            self.open.remove(&n);
            self.deadlines.remove(&n);
            if self.cell.profile() == Profile::OwnDeadline {
                self.contact.remove(&n);
            }
        }
        if r.why != "message" {
            return Ok(());
        }
        let mid = r.get("message_id")?;
        self.fact.h.dispatched.insert(mid, line(r));
        let s = &self.fact.h.sends[&mid];
        let d = &self.state[&n];
        match &self.messages[&mid] {
            Message::PreVoteResponse {
                round,
                granted: true,
                term,
                ..
            } => {
                if let Some(&idx) = self.open.get(&n)
                    && let poll = &mut self.fact.polls[idx]
                    && poll.life == life
                    && poll.round == *round
                    && *term <= d.term
                    && d.term.checked_add(1) == Some(round.prospective)
                    && d.tip() == round.last
                    && !poll.grants.contains_key(&s.from)
                {
                    poll.grants.insert(s.from, line(r));
                    // All declared native tapes have three distinct members.
                    if poll.grants.len() == 1 {
                        self.fact.support.insert(id, poll.line);
                    }
                } else {
                    self.fact.ignored.push(line(r));
                }
            }
            Message::RequestVoteResponse { granted: true, .. } => {
                if let Some((requested_life, term, proof)) = self.grants.get(&mid)
                    && *requested_life == life
                    && *term == d.term
                    && let Some(e) = self.fact.h.elections.iter_mut().rev().find(|e| {
                        e.owner == n
                            && e.life == life
                            && e.term == d.term
                            && e.lost.is_none()
                            && e.quorum.is_none()
                    })
                {
                    e.votes
                        .entry(s.from)
                        .or_insert_with(|| json!({"grant":proof,"dispatch":line(r)}));
                    if e.votes.len() + 1 > self.state.len() / 2 {
                        e.quorum = Some(Quorum {
                            input: id,
                            at: r.when,
                            line: line(r),
                        });
                        self.open.remove(&n);
                        self.leaders.insert(n);
                    }
                }
            }
            Message::AppendEntries { term, .. } if *term >= d.term => {
                // Receipt, not the success of its log check, establishes contact.
                self.contact.insert(n, (r.when, line(r), s.from));
                self.open.remove(&n);
                self.leaders.remove(&n);
                for e in &mut self.fact.h.elections {
                    if e.owner == n && e.term <= *term {
                        e.lost.get_or_insert(line(r));
                    }
                }
            }
            _ => (),
        }
        Ok(())
    }

    fn save(&mut self, r: &Event) -> Result<()> {
        let n = r.get::<NodeId>("node")?;
        let life = r.get("incarnation")?;
        let id = r.get("parent_input_id")?;
        let parent = self.inputs[&id];
        let l = line(r);
        let d = self.state.get_mut(&n).ok_or("unknown member")?;
        let h = &mut self.fact.h;
        match r.get::<Record>("record")? {
            Record::CurrentTerm { term } if term > d.term => {
                self.open.remove(&n);
                self.leaders.remove(&n);
                for e in &mut h.elections {
                    if e.owner == n && e.term < term {
                        e.lost.get_or_insert(l);
                    }
                }
                d.term = term;
                d.term_line = l;
                d.vote = None;
            }
            Record::ClearedVote { term } if term == d.term && d.vote.is_none() => (),
            Record::VotedFor { term, voted_for }
                if d.term == term
                    && term > 0
                    && (0..3).contains(&voted_for.0)
                    && d.vote.is_none_or(|v| v.0 == voted_for) =>
            {
                d.vote = Some((voted_for, l));
                self.open.remove(&n);
                if voted_for == n {
                    if d.term_line <= line(parent) {
                        return Err("self vote without same-answer term".into());
                    }
                    let supported = if self.cell.reset() {
                        parent.why == "wake"
                    } else {
                        self.fact.support.contains_key(&id)
                    };
                    if !supported {
                        self.fact.faults.push(json!({"line":l,"reason":"real election without triggering quorum or reset Wake"}));
                    }
                    h.elections.push(Election {
                        owner: n,
                        life,
                        term,
                        term_save: d.term_line,
                        self_vote: l,
                        votes: BTreeMap::new(),
                        quorum: None,
                        lost: None,
                    });
                }
            }
            Record::LogTruncate { len }
                if len < d.log.len() && len >= *self.committed.get(&n).unwrap_or(&0) =>
            {
                d.log.truncate(len)
            }
            Record::LogAppend { term, entry }
                if term > 0 && term <= d.term && term >= d.tip().term =>
            {
                let slot = d.log.len();
                let value = json!(entry);
                let p = Placement {
                    client: id,
                    term,
                    slot,
                    value,
                    save: l,
                };
                let occurrence = if parent.why == "client" {
                    if !self.leaders.contains(&n)
                        || entry != Entry::Command(parent.value("message")?)
                        || term != d.term
                        || h.clients.insert(id, p.clone()).is_some()
                    {
                        return Err("invalid client placement".into());
                    }
                    p
                } else if h.elections.iter().any(|e| {
                    e.owner == n
                        && e.term == term
                        && e.quorum.as_ref().is_some_and(|q| q.input == id)
                }) {
                    // This protocol placement is keyed by the leadership
                    // dispatch, never inserted in the client occurrence map.
                    if entry != Entry::Noop || self.fact.noops.insert(id, p.clone()).is_some() {
                        return Err("not exactly one leadership Noop".into());
                    }
                    p
                } else {
                    let mid = parent.get("message_id")?;
                    h.sends[&mid]
                        .placements
                        .iter()
                        .find(|x| x.slot == slot && x.term == term && x.value == p.value)
                        .ok_or("replication has no durable source")?
                        .clone()
                };
                d.log.push(occurrence);
            }
            _ => return Err("inconsistent durable prefix".into()),
        }
        Ok(())
    }

    fn send(&mut self, r: &Event) -> Result<()> {
        let n = r.get::<NodeId>("node")?;
        let life = r.get("incarnation")?;
        let input = r.get("parent_input_id")?;
        let parent = self.inputs[&input];
        let to = r.get("to")?;
        let mid = r.get("message_id")?;
        let l = line(r);
        let msg = r.get::<Message>("message")?;
        if n == to || !self.state.contains_key(&to) || !msg.valid(n) {
            return Err("invalid timed Raft frame".into());
        }
        let d = &self.state[&n];
        if msg.actual_term().is_some_and(|t| t != d.term) {
            return Err("send lacks durable term".into());
        }
        let mut s = Send {
            id: mid,
            from: n,
            life,
            to,
            input,
            line: l,
            at: r.when,
            serving: None,
            placements: vec![],
        };
        let h = &mut self.fact.h;
        match &msg {
            Message::PreVote { round } => {
                if self.cell.reset()
                    || parent.why != "wake"
                    || round.token != input
                    || round.last != d.tip()
                    || d.term.checked_add(1) != Some(round.prospective)
                {
                    return Err("incorrect advisory round".into());
                }
                let idx = *self.open.entry(n).or_insert_with(|| {
                    self.fact.polls.push(Transmission {
                        owner: n,
                        life,
                        at: r.when,
                        line: line(parent),
                        round: *round,
                        peers: BTreeMap::new(),
                        grants: BTreeMap::new(),
                    });
                    self.fact.polls.len() - 1
                });
                if self.fact.polls[idx].peers.insert(to, l).is_some() {
                    return Err("duplicate advisory destination".into());
                }
            }
            Message::PreVoteResponse { round, granted, .. } => {
                let req = parent.get("message_id")?;
                let sticky = self.contact.get(&n).is_some_and(|(a, _, _)| {
                    if self.cell.profile() == Profile::OwnDeadline {
                        self.deadlines.get(&n).is_some_and(|&t| r.when < t)
                    } else {
                        r.when - a < 8
                    }
                });
                let eligible = round.prospective > d.term
                    && round.last >= d.tip()
                    && !self.leaders.contains(&n)
                    && !sticky;
                if h.sends[&req].from != to
                    || self.messages[&req] != (Message::PreVote { round: *round })
                    || *granted != eligible
                {
                    return Err("advisory answer contradicts its request or contact".into());
                }
            }
            Message::RequestVote { term, last, .. } => {
                if d.vote.is_none_or(|(v, _)| v != n)
                    || *last != d.tip()
                    || !h.elections.iter().any(|e| {
                        e.owner == n
                            && e.life == life
                            && e.term == *term
                            && e.self_vote > line(parent)
                            && e.self_vote < l
                    })
                {
                    return Err("vote request escaped without durable self vote".into());
                }
            }
            Message::RequestVoteResponse {
                term,
                granted: true,
                ..
            } => {
                let req = parent.get("message_id")?;
                let request = &h.sends[&req];
                if let Message::RequestVote {
                    term: asked, last, ..
                } = &self.messages[&req]
                    && asked == term
                    && request.from == to
                    && *last >= d.tip()
                    && let Some((candidate, at)) = d.vote
                    && candidate == to
                    && at < l
                {
                    self.grants.insert(
                        mid,
                        (
                            request.life,
                            *term,
                            json!({"request_send":request.line,"request_dispatch":line(parent),
                        "voter_life":life,"term_save":d.term_line,"vote_save":at,"reply_send":l}),
                        ),
                    );
                } else {
                    h.unbacked_grants
                        .push(json!({"reply_send":l,"dispatch":line(parent)}));
                }
            }
            Message::RequestVoteResponse { granted: false, .. } => (),
            Message::AppendEntries {
                term,
                prev,
                entries,
                leader_commit,
                ..
            } => {
                let start = (prev.index + 1) as usize;
                if !self.leaders.contains(&n)
                    || start > d.log.len()
                    || (start > 0 && d.log[start - 1].term != prev.term)
                    || d.log.len() - start != entries.len()
                    || *leader_commit + 1 != *self.committed.get(&n).unwrap_or(&0) as i64
                {
                    return Err("unsupported leader, previous entry or commit boundary".into());
                }
                for (p, (t, e)) in d.log[start..].iter().zip(entries) {
                    if p.term != *t || p.value != json!(e) {
                        return Err("replication differs from durable log".into());
                    }
                    s.placements.push(p.clone());
                }
                s.serving = Some(*term);
                for e in &mut h.elections {
                    if e.owner != n && *term >= e.term {
                        e.lost.get_or_insert(l);
                    }
                }
            }
            Message::AppendEntriesResponse {
                success,
                match_index,
                ..
            } => {
                let req = parent.get("message_id")?;
                let Message::AppendEntries {
                    prev,
                    entries,
                    term,
                    ..
                } = &self.messages[&req]
                else {
                    return Err("unrelated replication reply".into());
                };
                if h.sends[&req].from != to {
                    return Err("reply to wrong leader".into());
                }
                if *success
                    && (*term != d.term
                        || *match_index != prev.index + entries.len() as i64
                        || (*match_index + 1) as usize > d.log.len()
                        || (prev.index >= 0 && d.log[prev.index as usize].term != prev.term)
                        || h.sends[&req]
                            .placements
                            .iter()
                            .any(|x| d.log[x.slot].client != x.client))
                {
                    return Err("unwitnessed replication claim".into());
                }
                h.replies.insert(req, mid);
            }
        }
        self.messages.insert(mid, msg);
        h.sends.insert(mid, s);
        Ok(())
    }

    fn commit(&mut self, r: &Event) -> Result<()> {
        let node = r.get::<NodeId>("node")?;
        let slot = r.get::<usize>("slot")?;
        let parent = self.inputs[&r.get("parent_input_id")?];
        let mid = parent.get("message_id")?;
        let d = &self.state[&node];
        let entry = d.log.get(slot).ok_or("unknown commit slot")?;
        let next = self.committed.entry(node).or_default();
        if slot != *next || entry.value != r.value("entry")? {
            return Err("out-of-order or differing Commit".into());
        }
        let supported = match &self.messages[&mid] {
            Message::AppendEntriesResponse {
                term,
                success: true,
                match_index,
                ..
            } if *term == d.term && self.leaders.contains(&node) => {
                // In a three-member cell this one distinct matching peer
                // plus the leader gives a majority for the current-term tip.
                *match_index >= slot as i64
                    && d.log
                        .get(*match_index as usize)
                        .is_some_and(|p| p.term == *term)
            }
            Message::AppendEntries {
                term,
                prev,
                entries,
                leader_commit,
                ..
            } if *term == d.term => {
                *leader_commit >= slot as i64
                    && prev.index + entries.len() as i64 >= slot as i64
                    && (prev.index == -1
                        || d.log
                            .get(prev.index as usize)
                            .is_some_and(|p| p.term == prev.term))
            }
            _ => false,
        };
        if !supported {
            return Err("Commit without current-term quorum or matched leader boundary".into());
        }
        *next += 1;
        self.fact.backs.insert(line(r), line(parent));
        self.fact.h.learned.push(Learned {
            node,
            life: r.get("incarnation")?,
            line: line(r),
            at: r.when,
            entry: entry.clone(),
        });
        Ok(())
    }
}
