//! The revision B rows are literal, including the marker hash domain.
//! Supplements and the queue discriminator are separate, never matrix credit.
use super::{policy::Paxos, wire::Config};
use crate::{
    NodeId, Result, Simulator, Slot, scenarios,
    tape::{self, Header, NodeSpec, WorldConfig},
    time,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::io::Write;
use std::sync::LazyLock;

pub(crate) const ALGORITHM: &str = "multi-paxos-time/1";
pub(crate) const PULL: &str = "multi-paxos-time-pull/1";
pub(crate) const AVAILABILITY: &str = "P.availability";
pub(crate) const BROKEN_START: &str = "P.broken-start";
pub(crate) const QUEUE: &str = "P.queue";
const EXTRA: &str = r#"{"D":3,"expect":{"acquisition":71,"knowledge":80,"open_work":"none","premise":"established"},"family":"P.queue","horizon":172,"id":"P.queue","network":[1,0,7],"s":41,"script":{"clients":["x3","y","x3"],"owner":1},"t0":44,"tail":3}"#;

#[derive(Serialize, Deserialize)]
pub(crate) struct Cell {
    pub id: String,
    pub family: String,
    pub s: u64,
    pub t0: u64,
    #[serde(rename = "D")]
    pub drain: u64,
    pub horizon: u64,
    pub tail: u64,
    pub network: [u64; 3],
    pub script: Value,
    pub expect: Value,
    #[serde(skip)]
    pub digest: String,
}
impl Cell {
    pub fn exhaustion(&self) -> bool {
        self.id == "P.exhaustion"
    }
    pub fn healing(&self) -> bool {
        self.family == "P.heal"
    }
    pub fn delayed(&self) -> bool {
        self.id == "P.heal"
    }
    pub fn retry(&self) -> bool {
        self.family == "P.retry"
    }
    pub fn returning(&self) -> bool {
        self.family == "P.return"
    }
    pub fn high_return(&self) -> bool {
        self.returning() && self.script["cuts"] == json!([9, 18])
    }
    pub fn orphan(&self) -> bool {
        self.family == "P.orphan"
    }
    pub fn hidden(&self) -> bool {
        matches!(self.family.as_str(), "P.hidden-one" | "P.hidden-two")
    }
    pub fn hidden_two(&self) -> bool {
        self.family == "P.hidden-two"
    }
    pub fn dead(&self) -> bool {
        self.family == "P.dead-campaigner"
    }
    pub fn nack_first(&self) -> bool {
        self.family == "P.nack-first"
    }
    pub fn sparse(&self) -> bool {
        matches!(self.family.as_str(), "P.sparse" | QUEUE)
    }
    pub fn control(&self) -> bool {
        matches!(self.family.as_str(), AVAILABILITY | BROKEN_START)
    }
    pub fn cold(&self) -> bool {
        self.family == "P.cold" || self.control()
    }
    pub fn failover(&self) -> bool {
        self.family == "P.failover"
    }
    pub fn immediate(&self) -> bool {
        self.family == "P.immediate"
    }
    pub fn race(&self) -> bool {
        self.family == "P.churn" || self.immediate()
    }
    fn colocated(&self) -> bool {
        self.cold()
            || self.failover()
            || self.orphan()
            || self.race()
            || self.returning()
            || self.exhaustion()
    }
    pub fn config(&self) -> Config {
        Config {
            case: self.id.clone(),
            immediate: self.immediate(),
            initial_round: if self.exhaustion() { u64::MAX } else { 1 },
            from_slot: Slot(0),
            proposers: if self.exhaustion() {
                vec![NodeId(0), NodeId(2)]
            } else {
                (0..if self.retry() { 1 } else { 3 }).map(NodeId).collect()
            },
            learners: (0..if self.hidden() { 2 } else { 3 }).map(NodeId).collect(),
            acceptors: if self.colocated() {
                (0..3).map(NodeId).collect()
            } else {
                (3..6).map(NodeId).collect()
            },
        }
    }
    pub fn members(&self) -> Vec<NodeId> {
        (0..if self.colocated() { 3 } else { 6 })
            .map(NodeId)
            .collect()
    }
}
static CELLS: LazyLock<Vec<Cell>> = LazyLock::new(|| {
    include_str!("first-b.jsonl")
        .lines()
        .chain(include_str!("colocated-b.jsonl").lines())
        .chain(include_str!("split-b.jsonl").lines())
        .chain(include_str!("churn-b.jsonl").lines())
        .chain(include_str!("immediate-b.jsonl").lines())
        .chain(include_str!("controls.jsonl").lines())
        .chain([EXTRA])
        .chain(include_str!("return.jsonl").lines())
        .chain(include_str!("retry.jsonl").lines())
        .chain(include_str!("heal.jsonl").lines())
        .chain(include_str!("exhaustion.jsonl").lines())
        .map(|row| {
            let mut c: Cell = serde_json::from_str(row).expect("frozen cell");
            c.digest = tape::hash(row.as_bytes());
            c
        })
        .collect()
});
pub(crate) fn names() -> impl Iterator<Item = &'static str> {
    CELLS.iter().map(|c| c.id.as_str())
}
pub(crate) fn cell(name: &str) -> Result<&'static Cell> {
    CELLS
        .iter()
        .find(|c| c.id == name)
        .ok_or_else(|| format!("unsupported timed Multi-Paxos case {name}"))
}
pub(crate) fn header(name: &str) -> Result<Header> {
    let c = cell(name)?;
    let cfg = c.config();
    let specs = c
        .members()
        .into_iter()
        .map(|node| NodeSpec {
            node,
            algorithm: ALGORITHM.into(),
            config: json!(cfg),
        })
        .collect();
    let [base_latency, jitter, seed] = c.network;
    let mut h = Header::new(
        name,
        seed,
        WorldConfig {
            base_latency,
            jitter,
            tick_interval: 0,
            deadlock_threshold: 0,
        },
        specs,
        cfg.acceptors,
    );
    h.schema = time::SCHEMA;
    Ok(h)
}
// Only the three colocated desks have a verified publication cursor.
// Bare cells keep their recorded heartbeat dialect.
pub(crate) fn desk(
    spec: &NodeSpec,
    records: &[Value],
    published: u64,
) -> Result<Box<dyn time::Node>> {
    let c = cell("P.cold.0000")?;
    if !c.members().contains(&spec.node) || spec.config != json!(c.config()) {
        return Err("pull requires three colocated Paxos desks".into());
    }
    let mut node = Paxos::restore(spec.node, c.config(), records)?;
    node.first_missing = Some(Slot(published));
    Ok(Box::new(node))
}

pub(crate) fn construct(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn time::Node>> {
    let cfg = Config::deserialize(&spec.config).map_err(|e| e.to_string())?;
    let c = cell(&cfg.case)?;
    if !c.members().contains(&spec.node) || spec.config != json!(c.config()) {
        return Err("timed Paxos configuration mismatch".into());
    }
    let node = Paxos::restore(spec.node, cfg, records)?;
    if c.id == BROKEN_START {
        return Ok(Box::new(BrokenStart(node)));
    }
    Ok(Box::new(node))
}

// A separately named defective inhabitant, not a scheduler fault. Strict
// replay sees the same missing effects. The account still requires them.
struct BrokenStart(Paxos);
impl time::Node for BrokenStart {
    fn receive(&mut self, ctx: &mut crate::Context, input: &time::Input) -> Option<time::Schedule> {
        let schedule = self.0.receive(ctx, input);
        if matches!(input.event, time::Event::Start) {
            None
        } else {
            schedule
        }
    }
}
// Literal hidden prefix. Each unexposed attempt ends at the reservation;
// kept attempts expose one acceptor, then drain for two advances.
fn hidden(w: &mut Simulator, two: bool) -> Result<()> {
    let others = [0, 1, 3, 4, 5].map(NodeId);
    for n in others {
        w.crash(n)?;
    }
    let owner = NodeId(2);
    for attempt in 1..=if two { 7 } else { 5 } {
        if attempt > 1 {
            w.recover(owner)?;
        }
        let keep = match attempt {
            5 if two => Some(NodeId(4)),
            5 | 7 => Some(NodeId(5)),
            _ => None,
        };
        if let Some(n) = keep {
            w.recover(n)?;
        }
        w.run(w.tick() + 30)?;
        if keep.is_none() {
            w.arm_crash(owner, w.next_input_id(), 1)?;
        }
        w.step()?;
        if let Some(n) = keep {
            w.crash(owner)?;
            w.run(w.tick() + 2)?;
            w.crash(n)?;
        }
    }
    for n in others {
        w.recover(n)?;
    }
    Ok(())
}

// By 43 old traffic has drained. Locate the next Wake by the published
// registration alone, not by searching future answers or a winning suffix.
fn dead_campaigner(w: &mut Simulator, c: &Cell) -> Result<u64> {
    let n = NodeId(1);
    w.run(40)?;
    w.crash(NodeId(0))?;
    w.run(43)?;
    let projection = w.check_projection()?;
    let clock = projection.clocks.get(&n).ok_or("no campaigner at 43")?;
    let due = clock
        .registration
        .and_then(|t| t.0.checked_sub(clock.offset))
        .filter(|t| (53..=63).contains(t))
        .ok_or("no campaigner Wake in [53,63]")?;
    w.run(due - 1)?;
    let count = c.script["cut"].as_u64().ok_or("missing campaign cut")? as usize;
    w.arm_crash(n, w.next_input_id(), count)?;
    w.step()?;
    Ok(w.tick())
}

fn lose_pair(w: &mut Simulator, until: u64) -> Result<()> {
    for n in [4, 5] {
        w.crash(NodeId(n))?;
    }
    w.run(until)?;
    for n in [4, 5] {
        w.recover(NodeId(n))?;
    }
    Ok(())
}

fn opening(w: &mut Simulator, c: &Cell) -> Result<u64> {
    let old = NodeId(0);
    if c.race() {
        w.spawn(old)?;
        w.crash(old)?;
        w.spawn(NodeId(2))?;
        w.run(c.s)?;
        w.spawn(NodeId(1))?;
        return Ok(0);
    }
    w.spawn_all()?;
    if c.exhaustion() {
        w.crash(old)?;
        w.partition(NodeId(2), old, 25)?;
        w.run(24)?;
        w.crash(NodeId(2))?;
        w.recover(old)?;
        w.run(25)?;
    } else if c.healing() {
        w.crash(NodeId(2))?;
        if c.delayed() {
            // The hold is exclusive: advance 35 drains in admission order.
            for (from, to) in [(0, 1), (1, 0), (5, 0)] {
                w.partition(NodeId(from), NodeId(to), 35)?;
            }
            w.run(12)?;
            w.client_message(old, json!({"type":"propose","value":"old"}))?;
            w.run(21)?;
            w.client_message(old, json!({"type":"propose","value":"interrupted"}))?;
            w.run(35)?;
        } else {
            w.run(12)?;
            w.client_message(old, json!({"type":"propose","value":"v"}))?;
            w.run(20)?;
            w.recover(NodeId(2))?;
            w.run(40)?;
            w.crash(old)?;
        }
    } else if c.retry() {
        lose_pair(w, 11)?;
    } else if c.returning() {
        // Each lost life finishes just the Save. Leave the next input
        // (including a same-tick Start) to the normal world ordering.
        for (i, cut) in c.script["cuts"]
            .as_array()
            .ok_or("missing cuts")?
            .iter()
            .enumerate()
        {
            if i != 0 {
                w.recover(old)?;
            }
            let due = cut.as_u64().ok_or("invalid cut tick")?;
            w.run(due - 1)?;
            w.arm_crash(old, w.next_input_id(), 1)?;
            w.step()?;
        }
        w.run(c.s)?;
        w.recover(old)?;
    } else if c.dead() {
        return dead_campaigner(w, c);
    } else if c.nack_first() {
        w.crash(NodeId(2))?;
        w.run(8)?;
        w.arm_crash(old, w.next_input_id(), 1)?;
        w.run(11)?;
        w.recover(old)?;
    } else if c.cold() {
        if c.id == AVAILABILITY {
            w.crash(NodeId(1))?;
            w.crash(NodeId(2))?;
        }
    } else if c.failover() {
        w.run(c.script["crash"].as_u64().ok_or("missing crash tick")?)?;
        w.crash(old)?;
    } else if c.hidden() {
        hidden(w, c.hidden_two())?;
    } else {
        w.run(40)?;
        if c.orphan() {
            w.arm_crash(old, w.next_input_id(), 3)?;
            w.client_message(old, json!({"type":"propose","value":"v"}))?;
        } else {
            for n in c.config().acceptors {
                w.crash(n)?;
            }
            for v in ["x0", "x1", "x2"] {
                w.client_message(old, json!({"type":"propose","value":v}))?;
            }
            w.run(41)?;
            w.client_message(old, json!({"type":"propose","value":"x3"}))?;
            w.crash(old)?;
            for n in c.config().acceptors {
                w.recover(n)?;
            }
        }
    }
    Ok(0)
}

pub(crate) fn capture(name: &str, output: Box<dyn Write>) -> Result<Simulator> {
    let c = cell(name)?;
    let mut w = Simulator::timed(header(name)?, output, scenarios::timed_factory)?;
    let origin = opening(&mut w, c)?;
    w.open_interval(&c.digest)?;
    if let Some(n) = c.script["pause"].as_u64() {
        // Pause the declared opportunity, even if testimony already
        // superseded it. No search for a surviving Wake.
        let fire = if n == 0 {
            9
        } else {
            c.script["fires"][n as usize - 1]
                .as_u64()
                .ok_or("missing fire")?
        };
        let target = NodeId(n as i32);
        w.run(fire - 1)?;
        w.pause(target)?;
        w.step()?;
        w.resume(target)?;
    }
    if c.retry() {
        w.run(20)?;
        w.client_message(NodeId(0), json!({"type":"propose","value":"v"}))?;
        lose_pair(&mut w, 22)?;
    }
    if name == QUEUE {
        for v in c.script["clients"].as_array().unwrap() {
            w.client_message(NodeId(1), json!({"type":"propose","value":v}))?;
        }
    }
    if c.exhaustion() {
        w.run(c.horizon)?;
        // A recorded construction failure is the expected observation.
        // Leave a wrong success (and its Start) to the reader too.
        let next = w.rows().len();
        if let Err(reason) = w.recover(NodeId(2))
            && !w
                .rows()
                .get(next)
                .is_some_and(|r| r.what == "recover" && r.fields["outcome"] == "failed")
        {
            return Err(reason);
        }
    }
    w.run(origin + c.horizon + c.tail)?;
    w.finalize("horizon")?;
    Ok(w)
}
