//! Independent recorded-time Paxos ledger. Projection already checks envelope
//! identity, serial drain and cuts. Here a dispatch creates answer obligations;
//! only a fulfilled result enters durable support, transport or knowledge.
mod desks;
mod obligations;
use crate::paxos_time::{
    cases,
    wire::{Ballot, Config, Message, Record, Report},
};
use crate::{
    Desire, Incarnation, InputId, MessageId, NodeId, Result, Slot,
    projection::Tape,
    tape::{Event, Header},
};
pub use desks::{Desks, read as desks};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Site {
    pub line: u64,
    pub when: u64,
    pub node: NodeId,
    pub life: Incarnation,
    pub input: InputId,
}
impl Site {
    fn dispatch(r: &Event) -> Result<Self> {
        Ok(Self {
            line: r.seq + 1,
            when: r.when,
            node: r.get("to")?,
            life: r.get("incarnation")?,
            input: r.get("input_id")?,
        })
    }
    fn result(r: &Event) -> Result<Self> {
        Ok(Self {
            line: r.seq + 1,
            when: r.when,
            node: r.get("node")?,
            life: r.get("incarnation")?,
            input: r.get("parent_input_id")?,
        })
    }
}
#[derive(Serialize, Clone)]
pub(crate) struct Packet {
    pub send: Site,
    pub to: NodeId,
    pub message: Message,
    pub responding_to: Option<MessageId>,
    pub delivered: Option<Site>,
    pub dropped: Option<u64>,
    pub backing: Option<Site>,
}
#[derive(Serialize, Clone)]
pub(crate) struct Vote {
    request: MessageId,
    reply: MessageId,
    pub request_send: Site,
    pub reply_send: Site,
    pub backing: Site,
    pub dispatch: Site,
}
#[derive(Serialize)]
pub(crate) struct Epoch {
    pub ballot: Ballot,
    pub reservation: Site,
    pub ready: Site,
    pub quorum: Vec<Vote>,
    pub beats: Vec<(NodeId, Site)>,
    pub preemption: Option<Site>,
    pub blocking: Option<Vec<Site>>,
    pub death: Option<u64>,
}
#[derive(Serialize, Clone)]
pub(crate) struct Occurrence {
    pub client: Site,
    pub value: Value,
}
#[derive(Serialize)]
pub(crate) struct Proposal {
    pub ballot: Ballot,
    pub slot: Slot,
    pub origin: Occurrence,
    pub issued: Site,
    pub adopted_from: Option<Site>,
    pub sends: Vec<Site>,
    pub supports: Vec<Site>,
    pub(crate) votes: BTreeMap<NodeId, Vote>,
    pub learned: Option<Site>,
}
#[derive(Serialize)]
pub(crate) struct Knowledge {
    pub at: Site,
    pub ballot: Ballot,
    pub slot: Slot,
    pub origin: Occurrence,
}
#[derive(Serialize, Default)]
pub(crate) struct Facts {
    pub reservations: Vec<(Ballot, Site)>,
    pub promises: Vec<(Ballot, Site)>,
    pub packets: BTreeMap<MessageId, Packet>,
    pub clients: Vec<Occurrence>,
    // Inferred from the serviced opportunity and dispatches, not a
    // snapshot of the node. A crash discards the life and its FIFO.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub exhausted_queues: Vec<Occurrence>,
    pub proposals: Vec<Proposal>,
    pub epochs: Vec<Epoch>,
    pub knowledge: Vec<Knowledge>,
    pub retries: Vec<Site>,
    pub preemptions: Vec<Site>,
    pub publications: Vec<Value>,
    pub fault: Option<Value>,
}
impl Facts {
    fn find(&self, b: Ballot, s: Slot) -> Result<usize> {
        self.proposals
            .iter()
            .position(|p| p.ballot == b && p.slot == s)
            .ok_or_else(|| format!("no proposal for {b:?}, {s:?}"))
    }
    fn capacity(&mut self, n: usize) {
        for e in self
            .epochs
            .iter_mut()
            .filter(|e| e.blocking.is_none() && e.death.is_none() && e.preemption.is_none())
        {
            let mut higher = BTreeMap::new();
            for &(b, s) in &self.promises {
                if b > e.ballot {
                    higher.insert(s.node, s);
                }
            }
            if n - higher.len() <= n / 2 {
                e.blocking = Some(higher.into_values().collect());
            }
        }
    }
}

#[derive(Default)]
struct Durable {
    promise: Option<(Ballot, Site)>,
    suffix: BTreeMap<Slot, (Report, Site)>,
    reserved: Option<(Ballot, Site)>,
}
// Anchors are local observations. No deadlines or phase labels are read
// from the node. A life exists from Start until its own crash.
#[derive(Default)]
struct Life {
    seen: Option<Ballot>,
    grace: Option<Ballot>,
    idle: Option<u64>,
    exhausted: bool,
    p1: Option<u64>,
    p2: Option<u64>,
    heartbeat: Option<u64>,
    published: Option<u64>,
    campaign: Option<(Ballot, Site)>,
    epoch: Option<usize>,
    polls: BTreeMap<NodeId, (Vote, Vec<Report>)>,
    queue: VecDeque<Occurrence>,
    allocated: Option<Slot>,
    learned: BTreeSet<Slot>,
}
#[derive(Default)]
struct Answer {
    effects: VecDeque<Desire>,
    schedule: Option<Option<u64>>,
    packet: Option<MessageId>,
    learning: Option<usize>,
}
impl Answer {
    fn send(&mut self, to: NodeId, m: &Message) {
        self.effects.push_back(Desire::Send {
            to,
            message: json!(m),
        });
    }
    fn save(&mut self, r: Record) {
        self.effects.push_back(Desire::Save { record: json!(r) });
    }
    fn check(&mut self, r: &Event) -> Result<()> {
        if let Some(d) = self.effects.pop_front() {
            if r.why == "schedule" || r.desire()? != d {
                return Err(format!(
                    "expected {}, saw {} {}",
                    json!(d),
                    r.why,
                    json!(r.fields)
                ));
            }
        } else if let Some(t) = self.schedule.take() {
            if r.why != "schedule" || r.get::<Option<u64>>("deadline")? != t {
                return Err(format!(
                    "expected terminal Schedule({t:?}), saw {}",
                    json!(r.fields)
                ));
            }
        } else {
            return Err(format!("unexpected {} {}", r.why, json!(r.fields)));
        }
        Ok(())
    }
}

#[derive(Default)]
struct Fold {
    facts: Facts,
    durable: BTreeMap<NodeId, Durable>,
    lives: BTreeMap<NodeId, Life>,
    answer: Answer,
}
impl Fold {
    fn result(&mut self, r: &Event, c: &Config) -> Result<()> {
        let s = Site::result(r)?;
        let d = self.durable.entry(s.node).or_default();
        let l = self.lives.get_mut(&s.node).ok_or("result outside life")?;
        let f = &mut self.facts;
        match r.why.as_str() {
            "save" => match r.get::<Record>("record")? {
                Record::CampaignReserved { ballot } => {
                    d.reserved = Some((ballot, s));
                    l.campaign = d.reserved;
                    l.seen = Some(ballot);
                    f.reservations.push((ballot, s));
                }
                Record::Promised { ballot, .. } => {
                    d.promise = Some((ballot, s));
                    l.seen = l.seen.max(Some(ballot));
                    f.promises.push((ballot, s));
                    f.capacity(c.acceptors.len());
                }
                Record::Accepted {
                    ballot,
                    slot,
                    value,
                } => {
                    let idx = f.find(ballot, slot)?;
                    if d.promise.map(|p| p.0) != Some(ballot)
                        || f.proposals[idx].origin.value != value
                    {
                        return Err("acceptance without matching promise and proposal".into());
                    }
                    d.suffix.insert(
                        slot,
                        (
                            Report {
                                slot,
                                ballot,
                                value,
                            },
                            s,
                        ),
                    );
                    f.proposals[idx].supports.push(s);
                }
            },
            "send" => {
                let m = r.get::<Message>("message")?;
                let to = r.get("to")?;
                let backing = match &m {
                    Message::Promise { .. } | Message::Nack { .. } => {
                        Some(d.promise.ok_or("no durable promise")?.1)
                    }
                    Message::Accepted { slot, .. } => {
                        Some(d.suffix.get(slot).ok_or("no durable acceptance")?.1)
                    }
                    Message::Chosen { ballot, slot, .. } => Some(
                        f.proposals[f.find(*ballot, *slot)?]
                            .learned
                            .ok_or("no Accepted quorum")?,
                    ),
                    _ => {
                        let (b, site) = l.campaign.ok_or("send without fulfilled reservation")?;
                        match &m {
                            Message::Heartbeat { ballot } if *ballot == b => f.epochs
                                [l.epoch.ok_or("no Ready quorum")?]
                            .beats
                            .push((to, s)),
                            Message::Accept { ballot, slot, .. } if *ballot == b => {
                                let i = f.find(b, *slot)?;
                                f.proposals[i].sends.push(s);
                            }
                            Message::Prepare { ballot, .. } | Message::Announce { ballot }
                                if *ballot == b => {}
                            _ => return Err("unreserved send".into()),
                        }
                        Some(site)
                    }
                };
                f.packets.insert(
                    r.get("message_id")?,
                    Packet {
                        send: s,
                        to,
                        message: m,
                        responding_to: self.answer.packet,
                        delivered: None,
                        dropped: None,
                        backing,
                    },
                );
            }
            "commit" => {
                let p = &f.proposals[self.answer.learning.ok_or("commit without witness")?];
                f.knowledge.push(Knowledge {
                    at: s,
                    ballot: p.ballot,
                    slot: p.slot,
                    origin: p.origin.clone(),
                });
            }
            "schedule" => l.published = r.get("deadline")?,
            _ => return Err("unsupported effect".into()),
        }
        Ok(())
    }
    fn step(&mut self, r: &Event, c: &Config) -> Result<()> {
        match r.what.as_str() {
            "dispatch" => {
                let s = Site::dispatch(r)?;
                let d = self.durable.entry(s.node).or_default();
                let l = self.lives.entry(s.node).or_default();
                self.answer = obligations::derive(r, s, c, d, l, &mut self.facts)?;
            }
            "desire" => self.answer.check(r)?,
            "close" => {
                if let Some(wanted) = self.answer.effects.front() {
                    return Err(format!("omitted {}", json!(wanted)));
                }
                if let Some(t) = self.answer.schedule {
                    return Err(format!("omitted terminal Schedule({t:?})"));
                }
            }
            "result" if r.fields["outcome"] == "fulfilled" => self.result(r, c)?,
            "drop" if r.why == "message" => {
                self.facts
                    .packets
                    .get_mut(&r.get("message_id")?)
                    .ok_or("unsourced drop")?
                    .dropped = Some(r.seq + 1);
            }
            "crash" => {
                let n = r.get("node")?;
                if let Some(l) = self.lives.remove(&n)
                    && let Some(i) = l.epoch
                {
                    self.facts.epochs[i].death = Some(r.seq + 1);
                }
            }
            _ => (),
        }
        Ok(())
    }
}
pub(crate) fn read(rows: &[Event], c: &Config) -> Facts {
    let mut fold = Fold::default();
    for r in rows {
        if let Err(reason) = fold.step(r, c) {
            fold.facts.fault =
                Some(json!({"line":r.seq+1,"when":r.when,"reason":reason,"through_line":r.seq}));
            break;
        }
    }
    for l in fold.lives.into_values().filter(|l| l.exhausted) {
        fold.facts.exhausted_queues.extend(l.queue);
    }
    fold.facts
}
pub(crate) fn declaration(h: &Header) -> Result<&'static cases::Cell> {
    let mut expected = cases::header(&h.scenario)?;
    expected.implementation = h.implementation.clone();
    if h != &expected {
        return Err("not the declared timed Paxos configuration".into());
    }
    cases::cell(&h.scenario)
}
pub fn examine(t: &Tape) -> Result<Value> {
    let c = declaration(t.projection.header.as_ref().ok_or("missing header")?)?;
    let f = read(&t.rows, &c.config());
    Ok(
        json!({"version":"quorum-timed-paxos/1","source_sha256":t.sha256,"case":c.id,
        "line_numbers":"one-based","through_line":t.rows.len(),"tail":t.projection.tail(),
        "status":if f.fault.is_some(){"fault"}else{"consistent_prefix"},"facts":f}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn site(n: i32, t: u64) -> Site {
        Site {
            line: t,
            when: t,
            node: NodeId(n),
            life: Incarnation(0),
            input: InputId(t),
        }
    }
    #[test]
    fn capacity_needs_distinct_higher_promises_and_is_not_local_preemption() {
        let mut f = Facts::default();
        let ballot = Ballot(1, NodeId(0));
        f.epochs.push(Epoch {
            ballot,
            reservation: site(0, 1),
            ready: site(0, 5),
            quorum: vec![],
            beats: vec![],
            preemption: None,
            blocking: None,
            death: None,
        });
        f.promises = vec![
            (Ballot(2, NodeId(2)), site(5, 2)),
            (Ballot(3, NodeId(2)), site(5, 6)),
            (ballot, site(4, 3)),
        ];
        f.capacity(3);
        assert!(f.epochs[0].blocking.is_none());
        f.promises.push((Ballot(3, NodeId(2)), site(4, 7)));
        f.capacity(3);
        assert_eq!(
            f.epochs[0].blocking.as_deref(),
            Some(&[site(4, 7), site(5, 6)][..])
        );
        assert!(f.epochs[0].preemption.is_none());
    }
    #[test]
    fn dispatch_alone_is_not_an_omission_but_close_is() {
        let c = cases::cell("P.orphan.0000").unwrap().config();
        let start = Event::new(
            0,
            "0".into(),
            "dispatch",
            "start",
            json!({"to":0,"incarnation":0,"input_id":1,"observed_at":130}),
        );
        let mut rows = vec![start];
        assert_eq!(read(&rows, &c).fault, None);
        let mut close = Event::new(0, "0".into(), "close", "receive", json!({"count":0}));
        close.seq = 1;
        rows.push(close);
        let err = read(&rows, &c).fault.unwrap();
        assert_eq!(err["line"], 2);
        assert!(err["reason"].as_str().unwrap().contains("139"));
    }
}
