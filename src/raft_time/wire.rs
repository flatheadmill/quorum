//! The tagged contract is deliberately not the legacy raw-entry dialect.
use crate::{InputId, NodeId, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into = "Value", try_from = "Value")]
pub(crate) enum Entry {
    Noop,
    Command(Value),
}

impl From<Entry> for Value {
    fn from(e: Entry) -> Self {
        match e {
            Entry::Noop => json!(["noop"]),
            Entry::Command(v) => json!(["cmd", v]),
        }
    }
}
impl TryFrom<Value> for Entry {
    type Error = String;
    fn try_from(raw: Value) -> Result<Self> {
        if let Value::Array(values) = raw {
            match values.as_slice() {
                [tag] if tag == "noop" => return Ok(Self::Noop),
                [tag, x] if tag == "cmd" => return Ok(Self::Command(x.clone())),
                _ => (),
            }
        }
        Err("invalid tagged Raft entry".into())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "record", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Record {
    CurrentTerm {
        term: u64,
    },
    ClearedVote {
        term: u64,
    },
    VotedFor {
        term: u64,
        voted_for: NodeId,
    },
    // A raw historical LogAppend can contain ["noop"] as client data.
    // Its record name is not valid in the tagged vocabulary.
    #[serde(rename = "tagged_log_append")]
    LogAppend {
        term: u64,
        entry: Entry,
    },
    LogTruncate {
        len: usize,
    },
}

// Lexicographic order is freshness order. Only the empty prefix has term 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Position {
    pub term: u64,
    pub index: i64,
}
impl Position {
    pub fn of(log: &[(u64, Entry)]) -> Self {
        Self {
            term: log.last().map_or(0, |e| e.0),
            index: log.len() as i64 - 1,
        }
    }
    fn valid(self) -> bool {
        if self.term == 0 {
            self.index == -1
        } else {
            (0..i64::MAX).contains(&self.index)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Round {
    pub candidate: NodeId,
    pub token: InputId,
    pub prospective: u64,
    pub last: Position,
}
impl Round {
    fn valid(self) -> bool {
        self.last.valid() && self.last.term < self.prospective
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Message {
    PreVote {
        round: Round,
    },
    PreVoteResponse {
        term: u64,
        voter: NodeId,
        round: Round,
        granted: bool,
    },
    RequestVote {
        term: u64,
        candidate: NodeId,
        last: Position,
    },
    RequestVoteResponse {
        term: u64,
        voter: NodeId,
        granted: bool,
    },
    AppendEntries {
        term: u64,
        leader: NodeId,
        prev: Position,
        entries: Vec<(u64, Entry)>,
        leader_commit: i64,
    },
    AppendEntriesResponse {
        term: u64,
        follower: NodeId,
        success: bool,
        match_index: i64,
    },
}

impl Message {
    pub fn actual_term(&self) -> Option<u64> {
        match self {
            Self::PreVote { .. } => None,
            Self::PreVoteResponse { term, .. }
            | Self::RequestVote { term, .. }
            | Self::RequestVoteResponse { term, .. }
            | Self::AppendEntries { term, .. }
            | Self::AppendEntriesResponse { term, .. } => Some(*term),
        }
    }
    // Structural and sender checks precede *all* term handling. A well-formed
    // response can report a higher term even if its echo is no longer ours.
    pub fn valid(&self, from: NodeId) -> bool {
        match self {
            Self::PreVote { round } => round.valid() && round.candidate == from,
            Self::PreVoteResponse { voter, round, .. } => *voter == from && round.valid(),
            Self::RequestVote {
                term,
                candidate,
                last,
            } => *candidate == from && last.valid() && last.term < *term,
            Self::RequestVoteResponse { voter, term, .. } => *voter == from && *term > 0,
            Self::AppendEntries {
                leader,
                term,
                prev,
                entries,
                leader_commit,
            } => {
                *leader == from
                    && *term > 0
                    && prev.valid()
                    && prev.term <= *term
                    && (-1..i64::MAX).contains(leader_commit)
                    && prev
                        .index
                        .checked_add(entries.len() as i64)
                        .is_some_and(|end| end < i64::MAX)
                    && entries
                        .iter()
                        .all(|(t, _)| *t > 0 && *t >= prev.term && t <= term)
                    && entries.windows(2).all(|w| w[0].0 <= w[1].0)
            }
            Self::AppendEntriesResponse {
                term,
                follower,
                success,
                match_index,
            } => {
                *follower == from
                    && *term > 0
                    && if *success {
                        (-1..i64::MAX).contains(match_index)
                    } else {
                        *match_index == -1
                    }
            }
        }
    }
}
