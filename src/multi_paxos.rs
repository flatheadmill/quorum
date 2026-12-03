//! Fixed-suffix Multi-Paxos: one campaign, FIFO proposals, and sparse learning.
//!
//! The node requests persistence before replies; the world's serial effect drain
//! fulfills those saves. Local state is not a recovery image. A Nack does not
//! retry or abandon a campaign, and learning is a value claim, not application.

use crate::{Context, Input, Node, NodeId, Result, Slot};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Ballot(pub u64, pub NodeId);

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InitialState {
    Empty,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Contract {
    #[serde(rename = "replacement-without-borrowed-memory/1")]
    Replacement,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub contract: Contract,
    pub acceptors: Vec<NodeId>,
    pub learners: Vec<NodeId>,
    pub proposers: Vec<NodeId>,
    #[serde(deserialize_with = "required")]
    pub active_proposer: Option<NodeId>,
    pub from_slot: Slot,
    pub initial_round: u64,
    pub initial_state: InitialState,
}

// A present null is a value. The custom field deserializer prevents Serde's
// missing-field treatment of Value and Option from silently supplying null.
fn required<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer)
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, bound(deserialize = "V: Deserialize<'de>"))]
struct AcceptedValue<V = Value> {
    slot: Slot,
    ballot: Ballot,
    #[serde(deserialize_with = "required")]
    value: V,
}

// Incoming messages own their JSON values. Outgoing messages borrow the values
// already held by a role; broadcasts serialize the same message for each peer.
#[derive(Debug, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    deny_unknown_fields,
    bound(deserialize = "V: Deserialize<'de>")
)]
enum Message<V = Value> {
    Propose {
        #[serde(deserialize_with = "required")]
        value: V,
    },
    Prepare {
        ballot: Ballot,
        from_slot: Slot,
    },
    Promise {
        ballot: Ballot,
        from_slot: Slot,
        accepted: Vec<AcceptedValue<V>>,
    },
    Accept {
        ballot: Ballot,
        slot: Slot,
        #[serde(deserialize_with = "required")]
        value: V,
    },
    Accepted {
        ballot: Ballot,
        slot: Slot,
        #[serde(deserialize_with = "required")]
        value: V,
    },
    Nack {
        rejected_ballot: Ballot,
        promised_ballot: Ballot,
    },
    Chosen {
        ballot: Ballot,
        slot: Slot,
        #[serde(deserialize_with = "required")]
        value: V,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(
    tag = "record",
    rename_all = "snake_case",
    deny_unknown_fields,
    bound(deserialize = "V: Deserialize<'de>")
)]
enum Record<V = Value> {
    CampaignReserved {
        ballot: Ballot,
    },
    Promised {
        from_slot: Slot,
        ballot: Ballot,
    },
    Accepted {
        slot: Slot,
        ballot: Ballot,
        #[serde(deserialize_with = "required")]
        value: V,
    },
}

pub fn propose(value: Value) -> Value {
    serde_json::to_value(Message::Propose { value }).expect("serialize Multi-Paxos proposal")
}

struct Campaign {
    ballot: Ballot,
    promises: BTreeSet<NodeId>,
    reports: BTreeMap<(Slot, Ballot), Value>,
    adopted: BTreeMap<Slot, AcceptedValue>,
    ready: bool,
}

struct Proposal {
    value: Value,
    replies: BTreeSet<NodeId>,
    learned: bool,
}

pub struct MultiPaxosNode {
    node_id: NodeId,
    config: Config,
    quorum: usize,

    // Acceptor state: one watermark for the configured, unchanging suffix.
    promised: Option<Ballot>,
    accepted: BTreeMap<Slot, AcceptedValue>,

    // Proposer state: the first quorum freezes adoption for this sole campaign.
    campaign_round: u64,
    activated: bool,
    campaign: Option<Campaign>,
    waiting: VecDeque<Value>,
    next_slot: Slot,
    proposals: BTreeMap<Slot, Proposal>,

    // Both learning paths share this guard. Ballot is not part of a world claim.
    learned: BTreeMap<Slot, Value>,
}

fn members(ids: &mut [NodeId]) -> Result<()> {
    ids.sort_unstable();
    if ids.is_empty() || ids[0].0 < 0 || ids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err("Multi-Paxos membership must be nonempty, distinct and nonnegative".into());
    }
    Ok(())
}

fn contains(ids: &[NodeId], node: NodeId) -> bool {
    ids.binary_search(&node).is_ok()
}

fn broadcast<T: Serialize>(ctx: &mut Context, recipients: &[NodeId], message: &T) {
    for &to in recipients {
        ctx.send(to, message);
    }
}

fn learn(ctx: &mut Context, learned: &mut BTreeMap<Slot, Value>, slot: Slot, value: Value) {
    if let Some(previous) = learned.get(&slot) {
        assert_eq!(
            previous, &value,
            "contradictory learned values for one slot"
        );
        return;
    }
    ctx.commit(slot, &value);
    learned.insert(slot, value);
}

impl MultiPaxosNode {
    pub fn new(node_id: NodeId, config: Config) -> Result<Self> {
        Self::restore(node_id, config, &[])
    }

    pub fn restore(node_id: NodeId, mut config: Config, records: &[Value]) -> Result<Self> {
        members(&mut config.acceptors)?;
        members(&mut config.learners)?;
        members(&mut config.proposers)?;
        if config
            .active_proposer
            .is_some_and(|id| !contains(&config.proposers, id))
            || !(contains(&config.acceptors, node_id)
                || contains(&config.learners, node_id)
                || contains(&config.proposers, node_id))
        {
            return Err("Multi-Paxos node or active proposer is not a configured member".into());
        }
        let mut promised = None;
        let mut accepted: BTreeMap<Slot, AcceptedValue> = BTreeMap::new();
        let mut reserved = None;
        for (index, value) in records.iter().enumerate() {
            let invalid = |reason: &str| format!("Multi-Paxos record {index}: {reason}");
            let record = Record::<Value>::deserialize(value)
                .map_err(|error| invalid(&format!("invalid record: {error}")))?;
            match record {
                Record::CampaignReserved { ballot } => {
                    if config.active_proposer != Some(node_id) || ballot.1 != node_id {
                        return Err(invalid(
                            "campaign reservation is not owned by the active local proposer",
                        ));
                    }
                    if reserved.map_or(ballot.0 != config.initial_round, |round| ballot.0 <= round)
                    {
                        return Err(invalid(
                            "campaign reservation must begin at initial_round and strictly increase",
                        ));
                    }
                    reserved = Some(ballot.0);
                }
                Record::Promised { from_slot, ballot } => {
                    if !contains(&config.acceptors, node_id) {
                        return Err(invalid("promise belongs to a non-acceptor"));
                    }
                    if from_slot != config.from_slot {
                        return Err(invalid("promise from_slot differs from configured suffix"));
                    }
                    if !contains(&config.proposers, ballot.1) {
                        return Err(invalid("promise ballot owner is not a configured proposer"));
                    }
                    if promised.is_some_and(|previous| ballot <= previous) {
                        return Err(invalid("promise watermark must strictly increase"));
                    }
                    promised = Some(ballot);
                }
                Record::Accepted {
                    slot,
                    ballot,
                    value,
                } => {
                    if !contains(&config.acceptors, node_id) {
                        return Err(invalid("acceptance belongs to a non-acceptor"));
                    }
                    if slot < config.from_slot {
                        return Err(invalid("accepted slot precedes configured suffix"));
                    }
                    if !contains(&config.proposers, ballot.1) {
                        return Err(invalid(
                            "accepted ballot owner is not a configured proposer",
                        ));
                    }
                    if promised != Some(ballot) {
                        return Err(invalid(
                            "acceptance requires the exact current promise watermark",
                        ));
                    }
                    if let Some(previous) = accepted.get(&slot)
                        && ballot <= previous.ballot
                    {
                        return Err(invalid(if previous.value != value {
                            "conflicting acceptance at one slot and ballot"
                        } else {
                            "repeated acceptance at one slot and ballot"
                        }));
                    }
                    accepted.insert(
                        slot,
                        AcceptedValue {
                            slot,
                            ballot,
                            value,
                        },
                    );
                }
            }
        }
        let campaign_round = match reserved {
            Some(round) => round
                .checked_add(1)
                .ok_or("Multi-Paxos local campaign ballot space exhausted")?,
            None => config.initial_round,
        };
        Ok(Self {
            node_id,
            quorum: config.acceptors.len() / 2 + 1,
            next_slot: config.from_slot,
            config,
            promised,
            accepted,
            campaign_round,
            activated: false,
            campaign: None,
            waiting: VecDeque::new(),
            proposals: BTreeMap::new(),
            learned: BTreeMap::new(),
        })
    }

    fn owns_ballot(&self, sender: NodeId, ballot: Ballot) -> bool {
        sender == ballot.1 && contains(&self.config.proposers, sender)
    }

    fn start_campaign(&mut self, ctx: &mut Context) {
        if self.activated {
            return;
        }
        self.activated = true;
        if self.config.active_proposer != Some(self.node_id) {
            return;
        }
        let ballot = Ballot(self.campaign_round, self.node_id);
        // Serial draining must fulfill this identity before admitting a Prepare.
        ctx.save(Record::<&Value>::CampaignReserved { ballot });
        self.campaign = Some(Campaign {
            ballot,
            promises: BTreeSet::new(),
            reports: BTreeMap::new(),
            adopted: BTreeMap::new(),
            ready: false,
        });
        broadcast(
            ctx,
            &self.config.acceptors,
            &Message::<&Value>::Prepare {
                ballot,
                from_slot: self.config.from_slot,
            },
        );
    }

    fn stale(&self, ctx: &mut Context, sender: NodeId, ballot: Ballot) -> bool {
        if let Some(promised) = self.promised
            && ballot < promised
        {
            ctx.send(
                sender,
                Message::<&Value>::Nack {
                    rejected_ballot: ballot,
                    promised_ballot: promised,
                },
            );
            return true;
        }
        false
    }

    fn promise(&mut self, ctx: &mut Context, ballot: Ballot) {
        if self.promised.is_none_or(|previous| ballot > previous) {
            self.promised = Some(ballot);
            ctx.save(Record::<&Value>::Promised {
                from_slot: self.config.from_slot,
                ballot,
            });
        }
    }

    fn prepare(&mut self, ctx: &mut Context, sender: NodeId, ballot: Ballot, from_slot: Slot) {
        if !contains(&self.config.acceptors, self.node_id)
            || !self.owns_ballot(sender, ballot)
            || from_slot != self.config.from_slot
            || self.stale(ctx, sender, ballot)
        {
            return;
        }
        self.promise(ctx, ballot);
        let accepted = self
            .accepted
            .range(from_slot..)
            .map(|(&slot, entry)| AcceptedValue {
                slot,
                ballot: entry.ballot,
                value: &entry.value,
            })
            .collect();
        ctx.send(
            sender,
            Message::Promise {
                ballot,
                from_slot,
                accepted,
            },
        );
    }

    fn accept(
        &mut self,
        ctx: &mut Context,
        sender: NodeId,
        ballot: Ballot,
        slot: Slot,
        value: Value,
    ) {
        if !contains(&self.config.acceptors, self.node_id)
            || !self.owns_ballot(sender, ballot)
            || slot < self.config.from_slot
            || self.stale(ctx, sender, ballot)
        {
            return;
        }
        if let Some(previous) = self.accepted.get(&slot)
            && previous.ballot == ballot
        {
            assert_eq!(
                previous.value, value,
                "conflicting Accept at one slot and ballot"
            );
            ctx.send(
                sender,
                Message::Accepted {
                    ballot,
                    slot,
                    value: &previous.value,
                },
            );
            return;
        }
        self.promise(ctx, ballot);
        ctx.save(Record::Accepted {
            slot,
            ballot,
            value: &value,
        });
        ctx.send(
            sender,
            Message::Accepted {
                ballot,
                slot,
                value: &value,
            },
        );
        self.accepted.insert(
            slot,
            AcceptedValue {
                slot,
                ballot,
                value,
            },
        );
    }

    fn receive_promise(
        &mut self,
        ctx: &mut Context,
        sender: NodeId,
        ballot: Ballot,
        from_slot: Slot,
        accepted: Vec<AcceptedValue>,
    ) {
        let Some(campaign) = self.campaign.as_mut() else {
            return;
        };
        if campaign.ready
            || campaign.ballot != ballot
            || from_slot != self.config.from_slot
            || !contains(&self.config.acceptors, sender)
            || campaign.promises.contains(&sender)
        {
            return;
        }
        // A malformed report contributes no quorum weight. Do not normalize a
        // duplicate or unsorted suffix into a different, apparently valid one.
        let mut previous = None;
        for entry in &accepted {
            if entry.slot < from_slot
                || previous.is_some_and(|slot| entry.slot <= slot)
                || entry.ballot > ballot
                || !contains(&self.config.proposers, entry.ballot.1)
            {
                return;
            }
            previous = Some(entry.slot);
        }
        for entry in accepted {
            let key = (entry.slot, entry.ballot);
            if let Some(prior) = campaign.reports.get(&key) {
                assert_eq!(
                    entry.value, *prior,
                    "conflicting same-ballot Promise reports"
                );
            } else {
                campaign.reports.insert(key, entry.value);
            }
        }
        campaign.promises.insert(sender);
        if campaign.promises.len() == self.quorum {
            // Keep every reported ballot until the quorum is complete: even a
            // lower-ballot contradiction must not hide behind a higher value.
            // Ordered traversal leaves the highest accepted ballot per slot.
            for ((slot, ballot), value) in std::mem::take(&mut campaign.reports) {
                campaign.adopted.insert(
                    slot,
                    AcceptedValue {
                        slot,
                        ballot,
                        value,
                    },
                );
            }
            campaign.ready = true;
            self.propose_waiting(ctx);
        }
    }

    fn propose_waiting(&mut self, ctx: &mut Context) {
        let Some(campaign) = self.campaign.as_mut() else {
            return;
        };
        if !campaign.ready {
            return;
        }
        while !self.waiting.is_empty() {
            let slot = self.next_slot;
            let value = match campaign.adopted.remove(&slot) {
                Some(adopted) => adopted.value,
                None => self.waiting.pop_front().unwrap(),
            };
            self.next_slot = Slot(slot.0.checked_add(1).expect("Multi-Paxos slot overflow"));
            broadcast(
                ctx,
                &self.config.acceptors,
                &Message::Accept {
                    ballot: campaign.ballot,
                    slot,
                    value: &value,
                },
            );
            assert!(
                self.proposals
                    .insert(
                        slot,
                        Proposal {
                            value,
                            replies: BTreeSet::new(),
                            learned: false,
                        },
                    )
                    .is_none(),
                "proposal for a slot is immutable"
            );
        }
    }

    fn receive_accepted(
        &mut self,
        ctx: &mut Context,
        sender: NodeId,
        ballot: Ballot,
        slot: Slot,
        value: Value,
    ) {
        if !contains(&self.config.acceptors, sender)
            || self.campaign.as_ref().is_none_or(|c| c.ballot != ballot)
        {
            return;
        }
        let Some(proposal) = self.proposals.get_mut(&slot) else {
            return;
        };
        if proposal.value != value || proposal.learned || !proposal.replies.insert(sender) {
            return;
        }
        if proposal.replies.len() == self.quorum {
            proposal.learned = true;
            learn(ctx, &mut self.learned, slot, proposal.value.clone());
            broadcast(
                ctx,
                &self.config.learners,
                &Message::Chosen {
                    ballot,
                    slot,
                    value: &proposal.value,
                },
            );
        }
    }
}

impl Node for MultiPaxosNode {
    fn receive(&mut self, ctx: &mut Context, input: &Input) {
        match input {
            Input::Tick { .. } => self.start_campaign(ctx),
            Input::Client { payload, .. } => {
                let message = Message::<Value>::deserialize(payload)
                    .expect("strict parse Multi-Paxos client input");
                let Message::Propose { value } = message else {
                    panic!("Multi-Paxos client input must be Propose");
                };
                self.waiting.push_back(value);
                self.propose_waiting(ctx);
            }
            Input::Message { envelope, .. } => {
                let message = Message::<Value>::deserialize(&envelope.payload)
                    .expect("strict parse Multi-Paxos peer message");
                let sender = envelope.from;
                match message {
                    Message::Prepare { ballot, from_slot } => {
                        self.prepare(ctx, sender, ballot, from_slot)
                    }
                    Message::Promise {
                        ballot,
                        from_slot,
                        accepted,
                    } => self.receive_promise(ctx, sender, ballot, from_slot, accepted),
                    Message::Accept {
                        ballot,
                        slot,
                        value,
                    } => self.accept(ctx, sender, ballot, slot, value),
                    Message::Accepted {
                        ballot,
                        slot,
                        value,
                    } => self.receive_accepted(ctx, sender, ballot, slot, value),
                    Message::Nack { .. } => {
                        // No retry, preemption, or abandonment in Calm. Other
                        // acceptors' positive replies may still form a quorum.
                    }
                    Message::Chosen {
                        ballot,
                        slot,
                        value,
                    } => {
                        if contains(&self.config.learners, self.node_id)
                            && self.owns_ballot(sender, ballot)
                            && slot >= self.config.from_slot
                        {
                            learn(ctx, &mut self.learned, slot, value);
                        }
                    }
                    Message::Propose { .. } => {
                        panic!("Propose is a client input, not a peer message")
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod reconstruction_controls {
    use super::*;
    use crate::{DesireId, Envelope, InputId, MessageId};
    use serde_json::json;

    fn config(active: bool) -> Config {
        Config {
            contract: Contract::Replacement,
            acceptors: vec![NodeId(1), NodeId(2), NodeId(3)],
            learners: vec![NodeId(0)],
            proposers: vec![NodeId(0), NodeId(1), NodeId(2)],
            active_proposer: active.then_some(NodeId(0)),
            from_slot: Slot(0),
            initial_round: 2,
            initial_state: InitialState::Empty,
        }
    }

    fn answer(node: &mut MultiPaxosNode, input: Input) -> Value {
        let mut desires = Vec::new();
        node.receive(&mut Context::new(node.node_id, &mut desires), &input);
        serde_json::to_value(desires).unwrap()
    }

    fn message(node: &mut MultiPaxosNode, from: i32, payload: Value) -> Value {
        let to = node.node_id;
        answer(
            node,
            Input::Message {
                input_id: InputId(0),
                envelope: Envelope {
                    message_id: MessageId(0),
                    parent_desire_id: DesireId(0),
                    from: NodeId(from),
                    to,
                    payload,
                    send_tick: 0,
                    deliver_tick: 0,
                },
            },
        )
    }

    fn activate(node: &mut MultiPaxosNode) {
        answer(
            node,
            Input::Tick {
                input_id: InputId(0),
                to: NodeId(0),
            },
        );
    }

    #[test]
    fn omitted_acceptor_records_fail_literal_watermark_and_suffix_probes() {
        let records = [
            json!({"record":"promised","from_slot":0,"ballot":[4,2]}),
            json!({"record":"accepted","slot":0,"ballot":[4,2],"value":"saved"}),
        ];
        let mut honest = MultiPaxosNode::restore(NodeId(1), config(false), &records).unwrap();
        assert_eq!(
            message(
                &mut honest,
                0,
                json!({
                    "type":"prepare","from_slot":0,"ballot":[3,0]
                })
            ),
            json!([{"kind":"send","to":0,"message":{
                "type":"nack","rejected_ballot":[3,0],"promised_ballot":[4,2]
            }}])
        );
        // Deliberately wrong, test-private recovery: omit the fulfilled watermark.
        let mut wrong = MultiPaxosNode::restore(NodeId(1), config(false), &[]).unwrap();
        assert_eq!(
            message(
                &mut wrong,
                0,
                json!({
                    "type":"prepare","from_slot":0,"ballot":[3,0]
                })
            ),
            json!([
                {"kind":"save","record":{"record":"promised","from_slot":0,"ballot":[3,0]}},
                {"kind":"send","to":0,"message":{"type":"promise","from_slot":0,"ballot":[3,0],"accepted":[]}}
            ])
        );
        let probe = json!({"type":"prepare","from_slot":0,"ballot":[4,2]});
        assert_eq!(
            message(&mut honest, 2, probe.clone()),
            json!([{"kind":"send","to":2,"message":{
                "type":"promise","from_slot":0,"ballot":[4,2],
                "accepted":[{"slot":0,"ballot":[4,2],"value":"saved"}]
            }}])
        );
        // Deliberately wrong, test-private recovery: omit only the acceptance.
        let mut wrong = MultiPaxosNode::restore(NodeId(1), config(false), &records[..1]).unwrap();
        assert_eq!(
            message(&mut wrong, 2, probe),
            json!([{"kind":"send","to":2,"message":{
                "type":"promise","from_slot":0,"ballot":[4,2],"accepted":[]
            }}])
        );
    }

    #[test]
    fn predecessor_client_and_reply_memory_fail_distinct_literal_probes() {
        let records = [json!({"record":"campaign_reserved","ballot":[2,0]})];
        let mut honest = MultiPaxosNode::restore(NodeId(0), config(true), &records).unwrap();
        assert!(honest.campaign.is_none());
        assert!(honest.waiting.is_empty());
        assert!(honest.proposals.is_empty());
        assert!(honest.learned.is_empty());
        assert_eq!(honest.next_slot, Slot(0));
        assert!(!honest.activated);
        assert_eq!(honest.campaign_round, 3);
        activate(&mut honest);
        let mut wrong = MultiPaxosNode::restore(NodeId(0), config(true), &records).unwrap();
        activate(&mut wrong);
        // Deliberately wrong: retain a predecessor client without a new allowance.
        wrong.waiting.push_back(json!("borrowed-client"));
        let first = json!({"type":"promise","ballot":[3,0],"from_slot":0,"accepted":[]});
        let second = first.clone();
        assert_eq!(message(&mut honest, 1, first.clone()), json!([]));
        assert_eq!(message(&mut wrong, 1, first), json!([]));
        assert_eq!(message(&mut honest, 2, second.clone()), json!([]));
        assert_eq!(
            message(&mut wrong, 2, second),
            json!([
                {"kind":"send","to":1,"message":{"type":"accept","ballot":[3,0],"slot":0,"value":"borrowed-client"}},
                {"kind":"send","to":2,"message":{"type":"accept","ballot":[3,0],"slot":0,"value":"borrowed-client"}},
                {"kind":"send","to":3,"message":{"type":"accept","ballot":[3,0],"slot":0,"value":"borrowed-client"}}
            ])
        );

        let receipt = json!({"type":"accepted","ballot":[2,0],"slot":0,"value":"old-proposal"});
        assert_eq!(message(&mut honest, 2, receipt.clone()), json!([]));
        // Deliberately wrong: retain an old campaign, proposal and quorum member.
        wrong.campaign.as_mut().unwrap().ballot = Ballot(2, NodeId(0));
        wrong.proposals.insert(
            Slot(0),
            Proposal {
                value: json!("old-proposal"),
                replies: BTreeSet::from([NodeId(1)]),
                learned: false,
            },
        );
        assert_eq!(
            message(&mut wrong, 2, receipt),
            json!([
                {"kind":"commit","slot":0,"entry":"old-proposal"},
                {"kind":"send","to":0,"message":{"type":"chosen","ballot":[2,0],"slot":0,"value":"old-proposal"}}
            ])
        );
    }

    #[test]
    fn borrowed_learner_guard_suppresses_required_relearning() {
        let mut honest = MultiPaxosNode::restore(NodeId(0), config(false), &[]).unwrap();
        let announcement = json!({"type":"chosen","ballot":[2,1],"slot":0,"value":"old-choice"});
        assert_eq!(
            message(&mut honest, 1, announcement.clone()),
            json!([{"kind":"commit","slot":0,"entry":"old-choice"}])
        );
        // Deliberately wrong: the predecessor's volatile duplicate guard survives.
        let mut wrong = MultiPaxosNode::restore(NodeId(0), config(false), &[]).unwrap();
        wrong.learned.insert(Slot(0), json!("old-choice"));
        assert_eq!(message(&mut wrong, 1, announcement), json!([]));
    }
}
