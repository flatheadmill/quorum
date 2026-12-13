//! Literal revision B inputs, not a selection of observed winners.
use super::policy::{Profile, Raft};
use crate::tape::{self, Header, NodeSpec, WorldConfig};
use crate::{NodeId, Result, Simulator, scenarios, time};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::LazyLock;

pub(crate) const ALGORITHM: &str = "raft-time/1";
const MEMBERS: [NodeId; 3] = [NodeId(0), NodeId(1), NodeId(2)];
const MATRIX: &str = include_str!("raft-b.jsonl");

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Cell {
    pub id: String,
    pub family: String,
    pub network: [u64; 3],
    pub s: u64,
    #[serde(rename = "D")]
    pub drain: u64,
    pub t0: u64,
    pub horizon: u64,
    pub tail: u64,
    pub script: Value,
    pub expect: Value,
}
impl Cell {
    pub fn profile(&self) -> Profile {
        match self.family.as_str() {
            "R.reset-only" => Profile::ResetOnly,
            "R.old-reset" => Profile::OldReset,
            "R.equal" => Profile::Equal,
            "R.own-deadline" => Profile::OwnDeadline,
            "R.omit-heartbeat" => Profile::OmitHeartbeat,
            "R.noop-omitted-stale" | "R.noop-omitted-pair" => Profile::OmitNoop,
            _ => Profile::Frozen,
        }
    }
    pub fn inherited(&self) -> bool {
        self.script["m"].is_number()
    }
    pub fn reset(&self) -> bool {
        matches!(self.profile(), Profile::ResetOnly | Profile::OldReset)
    }
    pub fn live(&self) -> Vec<NodeId> {
        let absent = match self.family.as_str() {
            "R.grants"
            | "R.stale"
            | "R.noop-omitted-stale"
            | "R.high-term"
            | "R.old-reset"
            | "R.reset-only" => Some(NodeId(1)),
            "R.equal" | "R.own-deadline" | "R.pair" | "R.noop-omitted-pair" => Some(NodeId(0)),
            _ => None,
        };
        MEMBERS.into_iter().filter(|n| Some(*n) != absent).collect()
    }
    pub fn digest(&self) -> String {
        // Sorted JSON keys as in the literal compact matrix, no terminal newline.
        tape::hash(json!(self).to_string().as_bytes())
    }
    pub fn pause(&self) -> Option<NodeId> {
        self.script["pause"].as_i64().map(|i| NodeId(i as i32))
    }
}
static CELLS: LazyLock<BTreeMap<String, Cell>> = LazyLock::new(|| {
    let mut cells = BTreeMap::new();
    for line in MATRIX.lines() {
        let cell: Cell = serde_json::from_str(line).expect("sealed Raft cell");
        assert!(cells.insert(cell.id.clone(), cell).is_none());
    }
    for (name, horizon) in [("R.entries", 60), ("R.grants", 70)] {
        let cell = Cell {
            id: name.into(),
            family: name.into(),
            network: [1, 0, 7],
            s: 0,
            drain: 0,
            t0: 0,
            horizon,
            tail: 3,
            script: json!({}),
            expect: json!({"supplement":true}),
        };
        cells.insert(cell.id.clone(), cell);
    }
    cells
});
pub(crate) fn names() -> impl Iterator<Item = &'static str> {
    CELLS.keys().map(String::as_str)
}
pub(crate) fn cell(name: &str) -> Result<&'static Cell> {
    CELLS
        .get(name)
        .ok_or_else(|| format!("unknown timed Raft case {name}"))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    case: String,
    profile: Profile,
    members: Vec<NodeId>,
}
pub(crate) fn header(name: &str) -> Result<Header> {
    let c = cell(name)?;
    let [base_latency, jitter, seed] = c.network;
    let config = json!(Config {
        case: name.into(),
        profile: c.profile(),
        members: MEMBERS.to_vec()
    });
    let specs = MEMBERS
        .into_iter()
        .map(|node| NodeSpec {
            node,
            algorithm: ALGORITHM.into(),
            config: config.clone(),
        })
        .collect();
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
        MEMBERS.to_vec(),
    );
    h.schema = time::SCHEMA;
    Ok(h)
}
pub(crate) fn construct(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn time::Node>> {
    let cfg = Config::deserialize(&spec.config).map_err(|e| e.to_string())?;
    if cfg.members != MEMBERS || cfg.profile != cell(&cfg.case)?.profile() {
        return Err("timed Raft case/profile mismatch".into());
    }
    Ok(Box::new(Raft::restore(
        spec.node,
        &cfg.members,
        cfg.profile,
        records,
    )?))
}

// At each of the nine unit-delay boundaries there is exactly one incoming
// response. Arm before delivery; do not search for a favorable answer.
fn high(w: &mut Simulator) -> Result<()> {
    let [a, b, d] = MEMBERS;
    w.crash(b)?;
    for i in 0..9 {
        if i > 0 {
            w.recover(a)?;
            w.recover(d)?;
        }
        w.run(i * 18 + 17)?;
        w.arm_crash(a, w.next_input_id(), 2)?;
        w.step()?;
        w.crash(d)?;
    }
    w.recover(b)?;
    w.recover(d)
}

pub(crate) fn capture(name: &str, output: Box<dyn Write>) -> Result<Simulator> {
    let c = cell(name)?;
    let mut w = Simulator::timed(header(name)?, output, scenarios::timed_factory)?;
    let [a, b, d] = MEMBERS;
    w.spawn_all()?;
    match c.family.as_str() {
        "R.grants" => w.crash(b)?,
        "R.high-term" => high(&mut w)?,
        _ if c.reset() || c.script["rho"].is_number() => w.crash(a)?,
        _ => (),
    }
    if c.inherited() {
        let owner = if c.script["owner"] == 2 { b } else { a };
        let crash = c.script["crash"].as_u64().unwrap();
        let clean = c.script["mode"] == "clean1";
        w.run(crash - u64::from(clean))?;
        if !clean {
            w.arm_crash(owner, w.next_input_id(), 3)?;
        }
        w.client_message(owner, json!("x"))?;
        if clean {
            w.run(crash)?;
            w.crash(owner)?;
        }
        w.run(c.s)?;
        if owner == b {
            w.recover(a)?;
        }
    } else if c.reset() {
        w.run(40)?;
        w.client_message(b, json!("x"))?;
        w.run(50)?;
        w.crash(b)?;
        w.run(c.s)?;
        w.recover(a)?;
    } else if matches!(c.profile(), Profile::Equal | Profile::OwnDeadline) {
        w.run(30)?;
        w.client_message(a, json!("x"))?;
        w.run(40)?;
        w.crash(a)?;
    }
    w.run(c.s)?;
    w.open_interval(&c.digest())?;
    match c.family.as_str() {
        "R.one-way" => {
            w.partition(b, a, 1000)?;
            w.partition(d, a, 1000)?;
            w.client_message(a, json!("x"))?;
        }
        "R.isolated" => w.partition(a, d, 1000)?,
        "R.entries" => {
            w.run(30)?;
            for v in [Value::Null, json!(["noop"]), json!({"type":"noop"})] {
                w.client_message(a, v)?;
            }
            w.run(45)?;
            w.crash(d)?;
            w.recover(d)?;
        }
        "R.grants" => {
            w.partition(d, a, 34)?;
            w.run(17)?;
            w.crash(a)?;
            w.recover(a)?;
        }
        _ => (),
    }
    if let Some(n) = c.pause() {
        w.run(c.t0)?;
        let p = w.check_projection()?;
        let clock = p.clocks.get(&n).ok_or("missing pause target")?;
        let due = clock
            .registration
            .and_then(|t| t.0.checked_sub(clock.offset))
            .filter(|&t| t > c.t0)
            .ok_or("missing first election registration")?;
        w.run(due - 1)?;
        w.pause(n)?;
        w.step()?;
        w.resume(n)?;
    }
    w.run(c.horizon + c.tail)?;
    w.finalize("horizon")?;
    Ok(w)
}
