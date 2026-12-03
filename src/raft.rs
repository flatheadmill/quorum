//! Raft consensus over the effect-desire boundary.
//!
//! Only fulfilled local records reconstruct durable state. Roles, replication
//! bookkeeping, application knowledge and election clocks belong to one process.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use crate::{Context, Input, Node, NodeId, Result, Slot};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
struct Term(u64);

impl Term {
    fn next(self) -> Term {
        Term(self.0 + 1)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Message {
    Propose {
        value: Value,
    },
    RequestVote {
        term: Term,
        candidate_id: NodeId,
        last_log_index: i64,
        last_log_term: Option<Term>,
    },
    RequestVoteResponse {
        term: Term,
        vote_granted: bool,
    },
    AppendEntries {
        term: Term,
        leader_id: NodeId,
        prev_log_index: i64,
        prev_log_term: Option<Term>,
        entries: Vec<(Term, Value)>,
        leader_commit: i64,
    },
    AppendEntriesResponse {
        term: Term,
        success: bool,
        match_index: i64,
    },
}

pub fn propose(value: Value) -> Value {
    serde_json::to_value(Message::Propose { value }).expect("serialize raft propose")
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Serialize)]
#[serde(tag = "record", rename_all = "snake_case")]
enum PersistentRecord<'a> {
    CurrentTerm { term: Term },
    VotedFor { term: Term, voted_for: NodeId },
    ClearedVote { term: Term },
    LogAppend { term: Term, entry: &'a Value },
    LogTruncate { len: usize },
}

#[derive(Deserialize)]
#[serde(tag = "record", rename_all = "snake_case", deny_unknown_fields)]
enum DurableRecord {
    CurrentTerm {
        term: Term,
    },
    VotedFor {
        term: Term,
        voted_for: NodeId,
    },
    ClearedVote {
        term: Term,
    },
    LogAppend {
        term: Term,
        #[serde(deserialize_with = "required")]
        entry: Value,
    },
    LogTruncate {
        len: u64,
    },
}

// Value normally treats an absent field as null; durable evidence must contain it.
fn required<'de, D>(deserializer: D) -> std::result::Result<Value, D::Error>
where
    D: Deserializer<'de>,
{
    Value::deserialize(deserializer)
}

pub struct RaftNode {
    node_id: NodeId,
    quorum_size: i32,

    // Persistent state (Raft paper Figure 2), reconstructed from fulfilled saves.
    current_term: Term,
    voted_for: Option<NodeId>,
    log: Vec<(Term, Value)>,

    // Volatile state.
    commit_index: i64,
    last_applied: i64,
    role: Role,

    // Leader state.
    next_index: BTreeMap<NodeId, i64>,
    match_index: BTreeMap<NodeId, i64>,

    // Election state.
    votes_received: BTreeSet<NodeId>,
    election_timeout: u64,
    ticks_since_leader: u64,
}

impl RaftNode {
    pub fn new(node_id: NodeId, quorum_size: i32) -> Self {
        Self::with_election_timeout(node_id, quorum_size, 15 + (node_id.0 as u64 * 3))
    }

    pub fn with_election_timeout(node_id: NodeId, quorum_size: i32, election_timeout: u64) -> Self {
        Self {
            node_id,
            quorum_size,

            current_term: Term(0),
            voted_for: None,
            log: Vec::new(),

            commit_index: -1,
            last_applied: -1,
            role: Role::Follower,

            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),

            election_timeout,
            ticks_since_leader: 0,
            votes_received: BTreeSet::new(),
        }
    }

    /// Reconstructs only durable state, without a context or startup effects.
    pub fn restore(
        node_id: NodeId,
        count: i32,
        election_timeout: u64,
        records: &[Value],
    ) -> Result<Self> {
        if count <= 0 || node_id.0 < 0 || node_id.0 >= count || election_timeout == 0 {
            return Err("invalid Raft node configuration".into());
        }
        let mut node = Self::with_election_timeout(node_id, count, election_timeout);
        for (index, raw) in records.iter().enumerate() {
            // Deserialize from the reference: only an appended entry needs ownership.
            let record = DurableRecord::deserialize(raw)
                .map_err(|error| format!("invalid Raft durable record {index}: {error}"))?;
            let invalid = |reason| format!("inconsistent Raft durable record {index}: {reason}");
            match record {
                DurableRecord::CurrentTerm { term } => {
                    if term <= node.current_term {
                        return Err(invalid("current term must strictly increase"));
                    }
                    node.current_term = term;
                    // A crash may precede the following ClearedVote or VotedFor.
                    node.voted_for = None;
                }
                DurableRecord::VotedFor { term, voted_for } => {
                    if term != node.current_term {
                        return Err(invalid("vote is not in the current term"));
                    }
                    if voted_for.0 < 0 || voted_for.0 >= count {
                        return Err(invalid("vote candidate is not a configured member"));
                    }
                    if node
                        .voted_for
                        .is_some_and(|candidate| candidate != voted_for)
                    {
                        return Err(invalid("conflicting votes in the same term"));
                    }
                    node.voted_for = Some(voted_for);
                }
                DurableRecord::ClearedVote { term } => {
                    if term != node.current_term {
                        return Err(invalid("clear is not in the current term"));
                    }
                    if node.voted_for.is_some() {
                        return Err(invalid("same-term clear cannot erase a cast vote"));
                    }
                }
                DurableRecord::LogAppend { term, entry } => {
                    if term == Term(0) || term > node.current_term {
                        return Err(invalid(
                            "log term must be positive and no later than current term",
                        ));
                    }
                    if node.last_log_term().is_some_and(|previous| term < previous) {
                        return Err(invalid("log terms decrease"));
                    }
                    if node.log.len() >= i64::MAX as usize {
                        return Err(invalid("log exceeds the signed index range"));
                    }
                    node.log.push((term, entry));
                }
                DurableRecord::LogTruncate { len } => {
                    if len >= node.log.len() as u64 {
                        return Err(invalid("truncate must strictly shorten the log"));
                    }
                    node.log.truncate(len as usize);
                }
            }
        }
        Ok(node)
    }

    fn peers(&self) -> impl Iterator<Item = NodeId> + '_ {
        (0..self.quorum_size)
            .map(NodeId)
            .filter(move |peer| *peer != self.node_id)
    }

    fn majority(&self) -> usize {
        (self.quorum_size / 2 + 1) as usize
    }

    fn last_log_index(&self) -> i64 {
        self.log.len() as i64 - 1
    }

    fn last_log_term(&self) -> Option<Term> {
        self.log.last().map(|(term, _)| *term)
    }

    fn save_term(&self, ctx: &mut Context) {
        ctx.save(PersistentRecord::CurrentTerm {
            term: self.current_term,
        });
    }

    fn save_vote(&self, ctx: &mut Context, voted_for: NodeId) {
        ctx.save(PersistentRecord::VotedFor {
            term: self.current_term,
            voted_for,
        });
    }

    fn save_cleared_vote(&self, ctx: &mut Context) {
        ctx.save(PersistentRecord::ClearedVote {
            term: self.current_term,
        });
    }

    fn send_append_entries(&self, ctx: &mut Context, to: NodeId) {
        let next_idx = self.next_index.get(&to).copied().unwrap_or(0);
        let entries = if next_idx < self.log.len() as i64 {
            self.log[next_idx as usize..].to_vec()
        } else {
            Vec::new()
        };
        let prev_log_index = next_idx - 1;
        let prev_log_term = if prev_log_index >= 0 {
            Some(self.log[prev_log_index as usize].0)
        } else {
            None
        };

        ctx.send(
            to,
            Message::AppendEntries {
                term: self.current_term,
                leader_id: self.node_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
            },
        );
    }

    fn step_down(&mut self, ctx: &mut Context, term: Term) {
        self.current_term = term;
        self.role = Role::Follower;
        self.voted_for = None;
        self.ticks_since_leader = 0;
        self.save_term(ctx);
        self.save_cleared_vote(ctx);
    }

    fn start_election(&mut self, ctx: &mut Context) {
        self.current_term = self.current_term.next();
        self.role = Role::Candidate;
        self.voted_for = Some(self.node_id);
        self.votes_received = BTreeSet::from([self.node_id]);
        self.ticks_since_leader = 0;
        self.save_term(ctx);
        self.save_vote(ctx, self.node_id);

        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();
        for peer in self.peers().collect::<Vec<_>>() {
            ctx.send(
                peer,
                Message::RequestVote {
                    term: self.current_term,
                    candidate_id: self.node_id,
                    last_log_index,
                    last_log_term,
                },
            );
        }
    }

    fn become_leader(&mut self, ctx: &mut Context) {
        self.role = Role::Leader;
        let next = self.log.len() as i64;
        self.next_index = (0..self.quorum_size).map(|id| (NodeId(id), next)).collect();
        self.match_index = (0..self.quorum_size).map(|id| (NodeId(id), -1)).collect();
        self.match_index.insert(self.node_id, self.last_log_index());

        for peer in self.peers().collect::<Vec<_>>() {
            self.send_append_entries(ctx, peer);
        }
    }

    fn handle_message(&mut self, ctx: &mut Context, from: NodeId, message: Message) {
        match message {
            Message::Propose { value } => self.handle_propose(ctx, value),
            Message::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                if term > self.current_term {
                    self.step_down(ctx, term);
                }

                let mut vote_granted = false;
                if term >= self.current_term
                    && (self.voted_for.is_none() || self.voted_for == Some(candidate_id))
                {
                    let up_to_date = last_log_term > self.last_log_term()
                        || (last_log_term == self.last_log_term()
                            && last_log_index >= self.last_log_index());

                    if up_to_date {
                        vote_granted = true;
                        self.voted_for = Some(candidate_id);
                        self.save_vote(ctx, candidate_id);
                        // Granting a vote resets the election timer so the voter
                        // does not immediately mount a rival candidacy.
                        self.ticks_since_leader = 0;
                    }
                }

                ctx.send(
                    from,
                    Message::RequestVoteResponse {
                        term: self.current_term,
                        vote_granted,
                    },
                );
            }
            Message::RequestVoteResponse { term, vote_granted } => {
                self.handle_request_vote_response(ctx, from, term, vote_granted);
            }
            Message::AppendEntries {
                term,
                leader_id: _,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => {
                if term > self.current_term {
                    self.step_down(ctx, term);
                }

                // The last log index this RPC establishes agreement on. The
                // follower reports and bounds its commit by this, not by its own
                // last_log_index, which may carry a stale divergent tail this
                // RPC never confirmed.
                let last_new_index = prev_log_index + entries.len() as i64;
                let mut success = false;
                if term >= self.current_term {
                    // A current-term AppendEntries is from the live leader, so
                    // reset the election timer even if the log check fails. A
                    // stale-term one must not, or a deposed leader's heartbeat
                    // would suppress a needed election.
                    self.ticks_since_leader = 0;
                    self.role = Role::Follower;
                    let log_ok = if prev_log_index == -1 {
                        true
                    } else if (prev_log_index as usize) < self.log.len() {
                        Some(self.log[prev_log_index as usize].0) == prev_log_term
                    } else {
                        false
                    };

                    if log_ok {
                        self.merge_entries(ctx, prev_log_index, &entries);
                        if leader_commit > self.commit_index {
                            self.commit_index = leader_commit.min(last_new_index);
                            self.apply_committed(ctx);
                        }
                        success = true;
                    }
                }

                ctx.send(
                    from,
                    Message::AppendEntriesResponse {
                        term: self.current_term,
                        success,
                        match_index: if success { last_new_index } else { -1 },
                    },
                );
            }
            Message::AppendEntriesResponse {
                term,
                success,
                match_index,
            } => self.handle_append_entries_response(ctx, from, term, success, match_index),
        }
    }

    fn handle_propose(&mut self, ctx: &mut Context, value: Value) {
        if self.role != Role::Leader {
            return;
        }

        self.log.push((self.current_term, value.clone()));
        ctx.save(PersistentRecord::LogAppend {
            term: self.current_term,
            entry: &value,
        });
        self.match_index.insert(self.node_id, self.last_log_index());

        for peer in self.peers().collect::<Vec<_>>() {
            self.send_append_entries(ctx, peer);
        }
    }

    fn handle_request_vote_response(
        &mut self,
        ctx: &mut Context,
        from: NodeId,
        term: Term,
        vote_granted: bool,
    ) {
        if self.role != Role::Candidate {
            return;
        }
        if term > self.current_term {
            self.step_down(ctx, term);
            return;
        }
        // A response for anything but the current term is stale; drop it, or a
        // grant from an earlier candidacy would count toward this one.
        if term < self.current_term {
            return;
        }
        if vote_granted {
            self.votes_received.insert(from);
            if self.votes_received.len() >= self.majority() {
                self.become_leader(ctx);
            }
        }
    }

    fn merge_entries(&mut self, ctx: &mut Context, prev_log_index: i64, entries: &[(Term, Value)]) {
        for (offset, entry) in entries.iter().enumerate() {
            let log_index = prev_log_index + 1 + offset as i64;
            if (log_index as usize) < self.log.len() {
                if self.log[log_index as usize].0 != entry.0 {
                    self.log.truncate(log_index as usize);
                    ctx.save(PersistentRecord::LogTruncate {
                        len: log_index as usize,
                    });
                    self.log.push(entry.clone());
                    ctx.save(PersistentRecord::LogAppend {
                        term: entry.0,
                        entry: &entry.1,
                    });
                }
            } else {
                self.log.push(entry.clone());
                ctx.save(PersistentRecord::LogAppend {
                    term: entry.0,
                    entry: &entry.1,
                });
            }
        }
    }

    fn handle_append_entries_response(
        &mut self,
        ctx: &mut Context,
        from: NodeId,
        term: Term,
        success: bool,
        match_index: i64,
    ) {
        if self.role != Role::Leader {
            return;
        }
        if term > self.current_term {
            self.step_down(ctx, term);
            return;
        }
        // A response for anything but the current term is stale; drop it, or a
        // stale-term success would inflate match_index.
        if term < self.current_term {
            return;
        }
        if !success {
            let next_index = self.next_index.entry(from).or_insert(0);
            if *next_index > 0 {
                *next_index -= 1;
            }
            self.send_append_entries(ctx, from);
            return;
        }

        self.match_index.insert(from, match_index);
        self.next_index.insert(from, match_index + 1);
        self.try_advance_commit(ctx);
    }

    fn try_advance_commit(&mut self, ctx: &mut Context) {
        for index in (self.commit_index + 1..self.log.len() as i64).rev() {
            if self.log[index as usize].0 != self.current_term {
                continue;
            }

            let replicas = self
                .match_index
                .values()
                .filter(|&&match_index| match_index >= index)
                .count();
            if replicas >= self.majority() {
                self.commit_index = index;
                self.apply_committed(ctx);
                break;
            }
        }
    }

    fn apply_committed(&mut self, ctx: &mut Context) {
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            let (_, entry) = &self.log[self.last_applied as usize];
            // Raft owns the -1 sentinel. After increment, last_applied is a
            // real log index, so only a non-negative slot crosses the seam.
            ctx.commit(Slot(self.last_applied as u64), entry.clone());
        }
    }
}

impl Node for RaftNode {
    fn receive(&mut self, ctx: &mut Context, input: &Input) {
        match input {
            Input::Tick { .. } => {
                self.ticks_since_leader += 1;
                match self.role {
                    Role::Follower | Role::Candidate => {
                        if self.ticks_since_leader >= self.election_timeout {
                            self.start_election(ctx);
                        }
                    }
                    Role::Leader => {
                        if self.ticks_since_leader.is_multiple_of(5) {
                            for peer in self.peers().collect::<Vec<_>>() {
                                self.send_append_entries(ctx, peer);
                            }
                        }
                    }
                }
            }
            Input::Message { envelope, .. } => {
                let message: Message = serde_json::from_value(envelope.payload.clone())
                    .expect("strict parse raft message");
                self.handle_message(ctx, envelope.from, message);
            }
            Input::Client { payload, .. } => {
                let message: Message = serde_json::from_value(payload.clone())
                    .expect("strict parse raft client input");
                self.handle_message(ctx, NodeId::CLIENT, message);
            }
        }
    }
}

#[cfg(test)]
mod tape_diagnostic {
    use super::*;
    use crate::{
        projection::Tape,
        replay::{self, Mode},
        scenarios, tape,
    };
    use serde_json::json;
    use std::{cell::RefCell, io, rc::Rc};

    struct Observed {
        node: RaftNode,
        observations: Rc<RefCell<Vec<Value>>>,
    }
    impl Node for Observed {
        fn receive(&mut self, ctx: &mut Context, input: &Input) {
            self.node.receive(ctx, input);
            self.observations.borrow_mut().push(json!({"node":self.node.node_id,"input_id":input.input_id(),"role":format!("{:?}",self.node.role)}));
        }
    }
    #[test]
    fn reopen_with_one_new_observation_without_changing_protocol_answers() {
        let sim = scenarios::capture("raft", Box::new(io::sink())).unwrap();
        let bytes = tape::encode(sim.rows());
        let source = Tape::read(&bytes).unwrap();
        let observations = Rc::new(RefCell::new(Vec::new()));
        let report = replay::replay(&source, Mode::Diagnostic, |spec, records| {
            let count = spec.config["count"].as_i64().unwrap() as i32;
            let timeout = spec.config["election_timeout"].as_u64().unwrap();
            Ok(Box::new(Observed {
                node: RaftNode::restore(spec.node, count, timeout, records)?,
                observations: observations.clone(),
            }))
        })
        .unwrap();
        assert_eq!(report.completed_answers, source.projection.inputs.len());
        assert_eq!(observations.borrow().len(), report.dispatched_inputs);
        assert!(observations.borrow().iter().any(|v| v["role"] == "Leader"));
        assert!(
            !String::from_utf8(bytes.clone())
                .unwrap()
                .contains("\"role\"")
        );
        let directory =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target/slice2-evidence");
        std::fs::create_dir_all(&directory).unwrap();
        let mut diagnostics = String::new();
        for observation in observations.borrow().iter() {
            diagnostics.push_str(
                &json!({"source_sha256":source.sha256,"observation":observation}).to_string(),
            );
            diagnostics.push('\n');
        }
        std::fs::write(
            directory.join(format!("{}.diagnostics.jsonl", source.sha256)),
            diagnostics,
        )
        .unwrap();
        std::fs::write(
            directory.join(format!("{}.source.jsonl", source.sha256)),
            bytes.clone(),
        )
        .unwrap();
        assert_eq!(tape::hash(&bytes), source.sha256);
    }
}

#[cfg(test)]
mod reconstruction_controls {
    use super::*;
    use crate::{DesireId, Envelope, InputId, MessageId};
    use serde_json::json;

    fn answer(node: &mut RaftNode, input: Input) -> Value {
        let mut desires = Vec::new();
        node.receive(&mut Context::new(node.node_id, &mut desires), &input);
        serde_json::to_value(desires).unwrap()
    }

    fn message(payload: Value) -> Input {
        Input::Message {
            input_id: InputId(0),
            envelope: Envelope {
                message_id: MessageId(0),
                parent_desire_id: DesireId(0),
                from: NodeId(1),
                to: NodeId(0),
                payload,
                send_tick: 0,
                deliver_tick: 0,
            },
        }
    }

    #[test]
    fn literal_client_probe_rejects_borrowed_leader_role() {
        let records = [
            json!({"record":"current_term","term":2}),
            json!({"record":"voted_for","term":2,"voted_for":0}),
            json!({"record":"log_append","term":2,"entry":"saved"}),
        ];
        let mut honest = RaftNode::restore(NodeId(0), 3, 3, &records).unwrap();
        assert_eq!(honest.role, Role::Follower);
        assert_eq!(honest.commit_index, -1);
        assert_eq!(honest.last_applied, -1);
        assert!(honest.votes_received.is_empty());
        assert!(honest.next_index.is_empty());
        assert!(honest.match_index.is_empty());
        assert_eq!(honest.ticks_since_leader, 0);
        assert_eq!(honest.election_timeout, 3);
        let proposal = Input::Client {
            input_id: InputId(0),
            to: NodeId(0),
            payload: propose(json!("unsaved")),
        };
        assert_eq!(answer(&mut honest, proposal.clone()), json!([]));
        let old_grant = message(json!({
            "type":"request_vote_response","term":2,"vote_granted":true
        }));
        assert_eq!(answer(&mut honest, old_grant), json!([]));
        assert_eq!(answer(&mut honest, proposal.clone()), json!([]));

        // Deliberately wrong, test-private recovery: carry dead leader knowledge.
        let mut wrong = RaftNode::restore(NodeId(0), 3, 3, &records).unwrap();
        wrong.role = Role::Leader;
        wrong.next_index = (0..3).map(|id| (NodeId(id), 1)).collect();
        wrong.match_index = BTreeMap::from([(NodeId(0), 0)]);
        assert_eq!(
            answer(&mut wrong, proposal),
            json!([
                {"kind":"save","record":{"record":"log_append","term":2,"entry":"unsaved"}},
                {"kind":"send","to":1,"message":{
                    "type":"append_entries","term":2,"leader_id":0,
                    "prev_log_index":0,"prev_log_term":2,
                    "entries":[[2,"unsaved"]],"leader_commit":-1
                }},
                {"kind":"send","to":2,"message":{
                    "type":"append_entries","term":2,"leader_id":0,
                    "prev_log_index":0,"prev_log_term":2,
                    "entries":[[2,"unsaved"]],"leader_commit":-1
                }}
            ])
        );
    }

    #[test]
    fn literal_heartbeat_rejects_borrowed_commit_and_apply_cursors() {
        let records = [
            json!({"record":"current_term","term":2}),
            json!({"record":"log_append","term":1,"entry":"saved"}),
        ];
        let heartbeat = message(json!({
            "type":"append_entries","term":2,"leader_id":1,
            "prev_log_index":0,"prev_log_term":1,"entries":[],"leader_commit":0
        }));
        let mut honest = RaftNode::restore(NodeId(0), 3, 3, &records).unwrap();
        assert_eq!(
            answer(&mut honest, heartbeat.clone()),
            json!([
                {"kind":"commit","slot":0,"entry":"saved"},
                {"kind":"send","to":1,"message":{
                    "type":"append_entries_response","term":2,"success":true,"match_index":0
                }}
            ])
        );

        // Deliberately wrong, test-private recovery: carry dead application knowledge.
        let mut wrong = RaftNode::restore(NodeId(0), 3, 3, &records).unwrap();
        wrong.commit_index = 0;
        wrong.last_applied = 0;
        assert_eq!(
            answer(&mut wrong, heartbeat),
            json!([{"kind":"send","to":1,"message":{
                "type":"append_entries_response","term":2,"success":true,"match_index":0
            }}])
        );
    }
}
