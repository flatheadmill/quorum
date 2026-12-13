//! Typed evidence for the diagnostic Raft dialect. Everything here comes
//! from the tape: notably, neither role nor an election counter is an input.
use super::{Window, fulfilled, line};
use crate::tape::Event;
use crate::vote::{self, Message, Record};
use crate::{Incarnation, InputId, MessageId, NodeId, Result};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone, Serialize)]
pub(super) struct Placement {
    pub client: InputId,
    pub slot: usize,
    pub term: u64,
    pub value: Value,
    pub save: u64,
}
#[derive(Default)]
struct Durable {
    term: u64,
    term_line: u64,
    vote: Option<(NodeId, u64)>,
    log: Vec<Placement>,
}
impl Durable {
    fn last(&self) -> (Option<u64>, i64) {
        (self.log.last().map(|e| e.term), self.log.len() as i64 - 1)
    }
}
#[derive(Serialize)]
pub(super) struct Election {
    pub owner: NodeId,
    pub life: Incarnation,
    pub term: u64,
    pub(super) term_save: u64,
    pub(super) self_vote: u64,
    pub votes: BTreeMap<NodeId, Value>,
    pub quorum: Option<Quorum>,
    pub lost: Option<u64>,
}
#[derive(Serialize)]
pub(super) struct Quorum {
    pub input: InputId,
    pub at: u64,
    pub line: u64,
}
pub(super) struct Send {
    pub id: MessageId,
    pub from: NodeId,
    pub life: Incarnation,
    pub to: NodeId,
    pub input: InputId,
    pub line: u64,
    pub at: u64,
    pub serving: Option<u64>,
    pub placements: Vec<Placement>,
}
pub(super) struct Learned {
    pub node: NodeId,
    pub life: Incarnation,
    pub at: u64,
    pub line: u64,
    pub entry: Placement,
}

#[derive(Default)]
pub(super) struct History {
    pub elections: Vec<Election>,
    pub unbacked_grants: Vec<Value>,
    pub sends: BTreeMap<MessageId, Send>,
    pub clients: BTreeMap<InputId, Placement>,
    pub learned: Vec<Learned>,
    pub dispatched: BTreeMap<MessageId, u64>,
    pub replies: BTreeMap<MessageId, MessageId>,
    pub unattributed_replies: Vec<u64>,
}

// A grant is not a vote merely because its payload says so. Join the
// request, recipient's durable evidence and reply before giving it weight.
struct Grant {
    candidate: NodeId,
    life: Incarnation,
    term: u64,
    voter: NodeId,
    proof: Value,
}

struct Reader<'a> {
    case: &'a super::Case,
    majority: usize,
    state: BTreeMap<NodeId, Durable>,
    inputs: BTreeMap<InputId, &'a Event>,
    grants: BTreeMap<MessageId, Grant>,
    requests: BTreeMap<MessageId, (u64, Option<u64>, i64)>,
    h: History,
}

// Preserve the readable prefix and the first incompatible row. A protocol
// interpretation failure cannot invalidate independently measured host facts.
pub(super) fn read(w: &Window) -> (History, Option<(usize, String)>) {
    let mut reader = Reader {
        case: w.case,
        majority: w.case.members.len() / 2 + 1,
        state: w
            .case
            .members
            .iter()
            .map(|&n| (n, Durable::default()))
            .collect(),
        inputs: BTreeMap::new(),
        grants: BTreeMap::new(),
        requests: BTreeMap::new(),
        h: History::default(),
    };
    for (i, row) in w.outcome().iter().enumerate() {
        if let Err(reason) = reader.apply(row) {
            return (reader.h, Some((i, reason)));
        }
    }
    (reader.h, None)
}
impl<'a> Reader<'a> {
    fn apply(&mut self, row: &'a Event) -> Result<()> {
        match row.what.as_str() {
            "crash" => {
                let node = row.get::<NodeId>("node")?;
                for e in &mut self.h.elections {
                    if e.owner == node {
                        e.lost.get_or_insert(line(row));
                    }
                }
            }
            "dispatch" => self.dispatch(row)?,
            // Even a refused or abandoned desire must be in the dialect.
            "desire" if row.why == "send" => {
                vote::message(row.value("message")?)?;
            }
            "desire" if row.why == "save" => {
                decode_record(row)?;
            }
            _ if fulfilled(row, "save") => self.save(row)?,
            _ if fulfilled(row, "send") => self.send(row)?,
            _ if fulfilled(row, "commit") => self.commit(row)?,
            _ => (),
        }
        Ok(())
    }
    fn dispatch(&mut self, row: &'a Event) -> Result<()> {
        let l = line(row);
        let id = row.get("input_id")?;
        self.inputs.insert(id, row);
        if row.why == "client" {
            if !matches!(
                vote::message(row.value("message")?)?,
                Message::Propose { .. }
            ) {
                return Err(format!("line {l}: unexpected client dialect"));
            }
        } else if row.why == "message" {
            let mid = row.get("message_id")?;
            self.h.dispatched.insert(mid, l);
            let to = row.get::<NodeId>("to")?;
            let life = row.get::<Incarnation>("incarnation")?;
            if let Some(g) = self.grants.get(&mid) {
                for e in &mut self.h.elections {
                    if e.lost.is_none()
                        && e.quorum.is_none()
                        && e.owner == to
                        && to == g.candidate
                        && e.life == life
                        && life == g.life
                        && e.term == g.term
                        && self.state[&to].term == g.term
                    {
                        e.votes
                            .entry(g.voter)
                            .or_insert_with(|| json!({"grant":g.proof,"dispatch":l}));
                        if e.votes.len() + 1 == self.majority {
                            e.quorum = Some(Quorum {
                                input: id,
                                at: row.when,
                                line: l,
                            });
                        }
                    }
                }
            }
            if let Some(term) = self.h.sends[&mid].serving {
                for e in &mut self.h.elections {
                    if e.owner == to && term >= e.term {
                        e.lost.get_or_insert(l);
                    }
                }
            }
        }

        Ok(())
    }

    fn save(&mut self, row: &Event) -> Result<()> {
        let l = line(row);
        let owner = row.get::<NodeId>("node")?;
        let life = row.get("incarnation")?;
        let id = row.get("parent_input_id")?;
        let parent = self.inputs[&id];
        let d = self
            .state
            .get_mut(&owner)
            .ok_or("unconfigured diagnostic process")?;
        match decode_record(row)? {
            Record::CurrentTerm { term } => {
                if term <= d.term {
                    return Err(format!("line {l}: non-increasing term"));
                }
                d.term = term;
                d.term_line = l;
                d.vote = None;
                for e in &mut self.h.elections {
                    if term > e.term
                        && (owner == e.owner
                            || (self.case.live.contains(&owner) && parent.why == "wake"))
                    {
                        e.lost.get_or_insert(l);
                    }
                }
            }
            Record::ClearedVote { term } => {
                if term != d.term || d.vote.is_some() {
                    return Err(format!("line {l}: invalid vote clear"));
                }
            }
            Record::VotedFor { term, voted_for } => {
                if term != d.term
                    || d.vote.is_some_and(|(n, _)| n != voted_for)
                    || !self.case.members.contains(&voted_for)
                {
                    return Err(format!("line {l}: inconsistent vote"));
                }
                d.vote = Some((voted_for, l));
                if owner == voted_for && parent.why == "wake" && d.term_line > line(parent) {
                    self.h.elections.push(Election {
                        owner,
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
            Record::LogTruncate { len } => {
                if len > d.log.len() as u64 {
                    return Err(format!("line {l}: invalid truncation"));
                }
                d.log.truncate(len as usize);
            }
            Record::LogAppend { term, entry } => {
                let slot = d.log.len();
                let placement = if parent.why == "client" {
                    if term != d.term
                        || !matches!(vote::message(parent.value("message")?)?, Message::Propose{value} if value==entry)
                    {
                        return Err(format!("line {l}: placement differs from Client"));
                    }
                    let p = Placement {
                        client: id,
                        slot,
                        term,
                        value: entry,
                        save: l,
                    };
                    if self.h.clients.insert(id, p.clone()).is_some() {
                        return Err(format!("line {l}: client allocated twice"));
                    }
                    p
                } else {
                    let msg = parent.get("message_id")?;
                    self.h.sends[&msg]
                        .placements
                        .iter()
                        .find(|p| p.slot == slot && p.term == term && p.value == entry)
                        .ok_or_else(|| format!("line {l}: no matching replicated placement"))?
                        .clone()
                };
                d.log.push(placement);
            }
        }

        Ok(())
    }

    fn send(&mut self, row: &Event) -> Result<()> {
        let l = line(row);
        let owner = row.get::<NodeId>("node")?;
        let life = row.get("incarnation")?;
        let id = row.get("parent_input_id")?;
        let parent = self.inputs[&id];
        let d = &self.state[&owner];
        let mid = row.get("message_id")?;
        let to = row.get("to")?;
        if to == owner || !self.case.members.contains(&to) {
            return Err(format!("line {l}: invalid peer"));
        }
        let mut send = Send {
            id: mid,
            from: owner,
            life,
            to,
            input: id,
            line: l,
            at: row.when,
            serving: None,
            placements: vec![],
        };
        match vote::message(row.value("message")?)? {
            Message::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                if candidate_id == owner
                    && term == d.term
                    && d.vote
                        .is_some_and(|(n, at)| n == owner && at > line(parent))
                    && d.last() == (last_log_term, last_log_index)
                    && parent.why == "wake"
                {
                    self.requests
                        .insert(mid, (term, last_log_term, last_log_index));
                }
            }
            Message::RequestVoteResponse {
                term,
                vote_granted: true,
            } => {
                let request = parent
                    .get::<MessageId>("message_id")
                    .ok()
                    .and_then(|id| self.h.sends.get(&id));
                if let Some(request) = request
                    && let Some(&(asked, last, index)) = self.requests.get(&request.id)
                    && let Some((for_node, vote_line)) = d.vote
                    && asked == term
                    && d.term == term
                    && for_node == to
                    && request.from == to
                    && (last, index) >= d.last()
                    && vote_line < l
                {
                    let proof = json!({"request_send":request.line,"request_dispatch":line(parent),
                        "voter_life":life,"term_save":d.term_line,"vote_save":vote_line,"reply_send":l});
                    self.grants.insert(
                        mid,
                        Grant {
                            candidate: to,
                            life: request.life,
                            term,
                            voter: owner,
                            proof,
                        },
                    );
                } else {
                    self.h.unbacked_grants.push(
                        json!({"parent_send":request.map(|s|s.line),"parent_dispatch":line(parent),
                        "voter":owner,"reply_send":l,"term":term}),
                    );
                }
            }
            Message::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                ..
            } => {
                let start = prev_log_index
                    .checked_add(1)
                    .and_then(|i| usize::try_from(i).ok())
                    .ok_or_else(|| format!("line {l}: invalid previous index"))?;
                let previous = start
                    .checked_sub(1)
                    .and_then(|i| d.log.get(i))
                    .map(|p| p.term);
                if leader_id != owner || term != d.term || previous != prev_log_term {
                    return Err(format!("line {l}: invalid serving frame"));
                }
                if start > d.log.len() {
                    return Err(format!("line {l}: invalid replication prefix"));
                }
                for (p, (t, v)) in d.log[start..].iter().zip(&entries) {
                    if (p.term, &p.value) != (*t, v) {
                        return Err(format!("line {l}: differing replication entry"));
                    }
                    send.placements.push(p.clone());
                }
                if send.placements.len() != entries.len() {
                    return Err(format!("line {l}: undurable replication"));
                }
                send.serving = Some(term);
                for e in &mut self.h.elections {
                    if e.owner != owner && term >= e.term {
                        e.lost.get_or_insert(l);
                    }
                }
            }
            Message::AppendEntriesResponse { .. } => {
                if let Ok(req) = parent.get("message_id")
                    && let Some(original) = self.h.sends.get(&req)
                    && original.serving.is_some()
                    && original.from == to
                {
                    self.h.replies.insert(req, mid);
                } else {
                    // There is no request token in this dialect. A reply
                    // on another turn cannot discharge an attempt by guesswork.
                    self.h.unattributed_replies.push(l);
                }
            }
            Message::RequestVoteResponse {
                vote_granted: false,
                ..
            } => (),
            Message::Propose { .. } => {
                return Err(format!("line {l}: client command in peer traffic"));
            }
        }
        self.h.sends.insert(mid, send);

        Ok(())
    }

    fn commit(&mut self, row: &Event) -> Result<()> {
        let l = line(row);
        let owner = row.get::<NodeId>("node")?;
        let life = row.get("incarnation")?;
        let d = &self.state[&owner];
        let slot = row.get::<usize>("slot")?;
        let entry = d
            .log
            .get(slot)
            .ok_or_else(|| format!("line {l}: no durable placement at Commit"))?;
        if row.value("entry")? != entry.value {
            return Err(format!("line {l}: Commit differs from placement"));
        }
        self.h.learned.push(Learned {
            node: owner,
            life,
            at: row.when,
            line: l,
            entry: entry.clone(),
        });

        Ok(())
    }
}

fn decode_record(row: &Event) -> Result<Record> {
    let raw = row.value("record")?;
    if raw.get("record") == Some(&json!("log_append")) && raw.get("entry").is_none() {
        return Err(format!("line {}: missing log entry", line(row)));
    }
    serde_json::from_value(raw).map_err(|e| format!("line {}: invalid Raft record: {e}", line(row)))
}
