//! Interpret complete rows, including valid unfinished prefixes. No inhabitant
//! code runs here; fulfilled effects alone form the durable and chosen views.
use crate::tape::{self, Effect, Event, Header, actor, has_lives};
use crate::time::{self, Clock};
use crate::{
    CrashArm, Desire, DesireId, Envelope, Incarnation, Input, InputId, MessageId, NodeId, Result,
    Slot,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Clone, Debug)]
pub struct Answer {
    pub node: NodeId,
    pub input_id: InputId,
    pub incarnation: Incarnation,
    pub desires: Vec<(DesireId, Desire)>,
    pub schedule: Option<(DesireId, time::Schedule)>,
    pub closed: bool,
}
impl Answer {
    fn count(&self) -> usize {
        self.desires.len() + usize::from(self.schedule.is_some())
    }

    fn ids(&self) -> impl Iterator<Item = DesireId> + '_ {
        self.desires
            .iter()
            .map(|(id, _)| *id)
            .chain(self.schedule.map(|(id, _)| id))
    }

    fn matches(&self, index: usize, id: DesireId, effect: Effect) -> bool {
        match effect {
            Effect::Protocol(desire) => self.desires.get(index) == Some(&(id, desire)),
            Effect::Schedule(schedule) => {
                index == self.desires.len() && self.schedule == Some((id, schedule))
            }
        }
    }
}
#[derive(Clone, Debug)]
struct Drain {
    input_id: InputId,
    next: usize,
    attempt: Option<DesireId>,
}
#[derive(Clone, Debug)]
struct Step {
    ready: VecDeque<MessageId>,
    ticks: VecDeque<(NodeId, Incarnation)>,
}
#[derive(Clone, Debug, Serialize)]
pub struct Lifetime {
    pub incarnation: Incarnation,
    pub start_line: usize,
    pub end_line: Option<usize>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pending {
    pub message_id: MessageId,
    pub status: String,
    pub blocked_until: Option<u64>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Account {
    pub active_input: Option<InputId>,
    pub unreached_desires: Vec<DesireId>,
    pub open_attempts: Vec<DesireId>,
    pub queued: Vec<Pending>,
    pub arrived: Vec<MessageId>,
    pub clients: Vec<InputId>,
    pub due_messages: Vec<MessageId>,
    pub due_ticks: Vec<NodeId>,
    pub no_progress_due: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crash_arm: Option<CrashArm>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time: Option<TimeAccount>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeAccount {
    pub clocks: BTreeMap<NodeId, Clock>,
    pub awaiting_start: Option<NodeId>,
    pub due_wakes: Vec<NodeId>,
}
#[derive(Clone, Debug, Default)]
pub struct Projection {
    pub header: Option<Header>,
    /// One-based line. Setup ends just before this optional schema-3 marker.
    pub interval: Option<usize>,
    pub tick: u64,
    pub persistent: BTreeMap<NodeId, Vec<Value>>,
    pub chosen: BTreeMap<NodeId, BTreeMap<Slot, Value>>,
    pub pending: Vec<Envelope>,
    pub arrived: BTreeMap<MessageId, Envelope>,
    pub partitions: BTreeMap<(NodeId, NodeId), u64>,
    pub nodes: BTreeMap<NodeId, bool>, // true means unavailable
    pub incarnations: BTreeMap<NodeId, Incarnation>,
    pub lifetimes: BTreeMap<NodeId, Vec<Lifetime>>,
    pub message_incarnations: BTreeMap<MessageId, Incarnation>,
    pub claim_incarnations: BTreeMap<NodeId, BTreeMap<Slot, Incarnation>>,
    pub crash_arm: Option<CrashArm>,
    pub abandoned: BTreeMap<InputId, Vec<DesireId>>,
    pub inputs: BTreeMap<InputId, Input>,
    pub timed_inputs: BTreeMap<InputId, time::Input>,
    pub clocks: BTreeMap<NodeId, Clock>,
    awaiting_start: Option<NodeId>,
    pub input_lines: BTreeMap<InputId, usize>,
    pub answers: BTreeMap<InputId, Answer>,
    pub history: BTreeMap<MessageId, Vec<(usize, String)>>,
    pub finalized: bool,
    pub stopped: Option<String>,
    pub effects: usize,
    clients: BTreeMap<InputId, Input>,
    active: Option<Drain>,
    next_input: u64,
    next_desire: u64,
    next_message: u64,
    rows: usize,
    last_event: String,
    step: Option<Step>,
    no_progress_due: Option<u64>,
    last_progress: u64,
    chosen_count: usize,
}
pub struct Tape {
    pub rows: Vec<Event>,
    pub projection: Projection,
    pub sha256: String,
}
impl Tape {
    pub fn read(bytes: &[u8]) -> Result<Self> {
        let rows = tape::decode(bytes)?;
        let projection = Projection::from_rows(&rows)?;
        Ok(Self {
            rows,
            projection,
            sha256: tape::hash(bytes),
        })
    }
}
impl Projection {
    pub fn from_rows(rows: &[Event]) -> Result<Self> {
        let mut out = Self::default();
        for row in rows {
            out.apply(row)?;
        }
        Ok(out)
    }
    pub fn apply(&mut self, row: &Event) -> Result<()> {
        self.consume(row)
            .map_err(|e| format!("line {}: {e}", self.rows + 1))?;
        self.finish_step();
        self.rows += 1;
        self.last_event = row.what.clone();
        Ok(())
    }
    fn consume(&mut self, row: &Event) -> Result<()> {
        let schema = self.header.as_ref().map_or(1, |header| header.schema);
        row.check_shape(schema)?;
        require(
            row.seq == self.rows as u64,
            "event sequence is not consecutive",
        )?;
        require(!self.finalized, "event after scenario finalization")?;
        if self.rows == 0 {
            require(
                row.what == "header" && row.when == 0 && row.who == "bench",
                "first row must be the header at tick zero",
            )?;
            let header: Header = serde_json::from_value(Value::Object(row.fields.clone()))
                .map_err(|e| e.to_string())?;
            require(
                serde_json::to_value(&header).map_err(|e| e.to_string())?
                    == Value::Object(row.fields.clone()),
                "header is missing a required nested field",
            )?;
            require(
                (header.schema == 1 || has_lives(header.schema)) && header.clock == "logical_tick",
                "unsupported schema or clock",
            )?;
            require(
                header
                    .world
                    .base_latency
                    .checked_add(header.world.jitter)
                    .is_some(),
                "latency range overflows",
            )?;
            if header.schema == time::SCHEMA {
                require(
                    header.world.tick_interval == 0 && header.world.deadlock_threshold == 0,
                    "recorded time forbids legacy tick and deadlock policies",
                )?;
            }
            require(!header.nodes.is_empty(), "topology is empty")?;
            let mut ids = BTreeSet::new();
            for node in &header.nodes {
                require(
                    node.node.0 >= 0 && ids.insert(node.node),
                    "invalid or repeated node identity",
                )?;
                require(!node.algorithm.is_empty(), "algorithm identity is empty")?;
            }
            let mut members = BTreeSet::new();
            for node in &header.acceptors {
                require(
                    ids.contains(node) && members.insert(*node),
                    "invalid or repeated acceptor membership",
                )?;
            }
            require(
                !header.implementation.crate_name.is_empty()
                    && !header.implementation.version.is_empty(),
                "empty implementation identity",
            )?;
            require(
                hex(&header.implementation.revision, 40)
                    && hex(&header.implementation.source_sha256, 64),
                "invalid implementation content identity",
            )?;
            self.header = Some(header);
            return Ok(());
        }
        require(row.what != "header", "second header")?;
        if row.what == "advance" {
            require(
                row.when == self.tick.checked_add(1).ok_or("clock overflow")?,
                "clock must advance one tick",
            )?;
        } else {
            require(
                row.when == self.tick,
                "event time changed without an advance row",
            )?;
        }
        if self.stopped.is_some() {
            require(row.what == "finalize", "execution continued after refusal")?;
        }
        let cut_due = self.cut_due();
        if cut_due {
            require(
                row.what == "crash" || row.what == "finalize",
                "completed-effect boundary passed without its armed crash",
            )?;
        }
        if self
            .armed_answer()
            .is_some_and(|(arm, answer)| arm.completed_results > answer.count())
        {
            require(
                row.what == "finalize" && row.get::<String>("reason")? == "interrupted",
                "execution continued after an out-of-range scenario cut",
            )?;
        }
        if self.active.is_some() {
            require(
                matches!(
                    row.what.as_str(),
                    "desire" | "close" | "attempt" | "result" | "finalize"
                ) || (row.what == "crash" && cut_due),
                "new world activity before the current turn drained",
            )?;
        }
        // A prefix may stop before owed work. A later row cannot skip it.
        // Explicit interrupted/refused finalization records the remaining work.
        if row.what != "finalize" && self.active.is_none() && !cut_due {
            if let Some(node) = self.awaiting_start {
                let starts = row.what == "dispatch"
                    && row.why == "start"
                    && row.get::<NodeId>("to")? == node;
                let arms = row.what == "arm_crash"
                    && row.get::<NodeId>("node")? == node
                    && row.get::<InputId>("input_id")? == InputId(self.next_input);
                require(
                    starts || arms,
                    "construction must be followed by this life’s Start",
                )?;
            } else if self.no_progress_due.is_some() {
                require(
                    row.what == "deadlock",
                    "required no-progress observation omitted",
                )?;
            } else if let Some((id, _)) = self.clients.first_key_value() {
                require(
                    matches!(row.what.as_str(), "dispatch" | "drop")
                        && row.why == "client"
                        && row.get::<InputId>("input_id")? == *id,
                    "external client input must be dispatched or dropped immediately",
                )?;
            } else if let Some((id, _)) = self.arrived.first_key_value() {
                require(
                    row.what == "dispatch"
                        && row.why == "message"
                        && row.get::<MessageId>("message_id")? == *id,
                    "arrival must be followed immediately by its dispatch",
                )?;
            } else if let Some(step) = &self.step {
                if let Some(id) = step.ready.front() {
                    require(
                        matches!(row.what.as_str(), "arrive" | "drop")
                            && row.why == "message"
                            && row.get::<MessageId>("message_id")? == *id,
                        "frozen ready queue must drain in order before ticks or other work",
                    )?;
                } else if let Some((node, _)) = step.ticks.front() {
                    require(
                        row.what == "dispatch"
                            && row.why == "tick"
                            && row.get::<NodeId>("to")? == *node,
                        "configured tick dispatch omitted or reordered",
                    )?;
                } else if let Some(node) = self.due_wakes().next() {
                    require(
                        row.what == "dispatch"
                            && row.why == "wake"
                            && row.get::<NodeId>("to")? == node,
                        "due Wake omitted or reordered",
                    )?;
                }
            }
        }
        let expected_actor = match row.what.as_str() {
            "dispatch" => actor(row.get("to")?),
            "desire" | "close" => actor(row.get("node")?),
            _ => "bench".into(),
        };
        require(
            row.who == expected_actor,
            "actor does not own the witnessed operation",
        )?;
        if has_lives(schema) {
            if matches!(
                row.what.as_str(),
                "dispatch" | "desire" | "close" | "attempt" | "result"
            ) {
                let node = if row.what == "dispatch" {
                    row.get::<NodeId>("to")?
                } else {
                    row.get("node")?
                };
                let incarnation = row.get("incarnation")?;
                require(
                    self.nodes.get(&node) == Some(&false)
                        && self.incarnations.get(&node) == Some(&incarnation),
                    "operation is not owned by the live incarnation",
                )?;
                if matches!(row.what.as_str(), "attempt" | "result") && row.why == "send" {
                    require(
                        row.get::<Incarnation>("from_incarnation")? == incarnation,
                        "send source incarnation differs from its owner",
                    )?;
                }
            }
            if matches!(row.what.as_str(), "arrive" | "dispatch" | "drop") && row.why == "message" {
                require(
                    self.message_incarnations
                        .get(&row.get::<MessageId>("message_id")?)
                        == Some(&row.get("from_incarnation")?),
                    "envelope source incarnation differs from send ancestry",
                )?;
                if row.what != "drop" {
                    require(
                        self.incarnations.get(&row.get::<NodeId>("to")?)
                            == Some(&row.get("to_incarnation")?),
                        "delivery names the wrong recipient incarnation",
                    )?;
                }
            }
        }
        match row.what.as_str() {
            "interval" => {
                require(
                    self.interval.is_none() && self.tail() == "between_turns",
                    "interval must open once between turns",
                )?;
                require(
                    hex(&row.get::<String>("case_sha256")?, 64),
                    "invalid case digest",
                )?;
                self.interval = Some(self.rows + 1);
            }
            "arm_crash" => {
                require(
                    self.crash_arm.is_none() && self.step.is_none(),
                    "crash arm already pending or step unfinished",
                )?;
                let arm = CrashArm {
                    node: row.get("node")?,
                    incarnation: row.get("incarnation")?,
                    input_id: row.get("input_id")?,
                    completed_results: row.get("completed_results")?,
                };
                self.alive(arm.node)?;
                require(
                    self.incarnations[&arm.node] == arm.incarnation
                        && arm.input_id.0 >= self.next_input,
                    "crash arm does not name a future input of the live incarnation",
                )?;
                self.crash_arm = Some(arm);
            }
            "advance" => {
                self.tick = row.when;
                for clock in self.clocks.values() {
                    clock.observe(self.tick)?;
                }
                let ready = self
                    .pending
                    .iter()
                    .filter(|e| {
                        e.deliver_tick <= self.tick && !self.blocked(e) && !self.paused(e.to)
                    })
                    .map(|e| e.message_id)
                    .collect();
                let interval = self.header.as_ref().unwrap().world.tick_interval;
                let ticks = if interval > 0 && self.tick.is_multiple_of(interval) {
                    self.nodes
                        .iter()
                        .filter(|(_, crashed)| !**crashed)
                        .map(|(node, _)| (*node, self.incarnations[node]))
                        .collect()
                } else {
                    VecDeque::new()
                };
                self.step = Some(Step { ready, ticks });
            }
            "spawn" => {
                let node: NodeId = row.get("node")?;
                require(
                    self.header
                        .as_ref()
                        .unwrap()
                        .nodes
                        .iter()
                        .any(|n| n.node == node),
                    "spawn outside topology",
                )?;
                require(!self.nodes.contains_key(&node), "node spawned twice")?;
                if has_lives(schema) {
                    require(
                        row.get::<Incarnation>("incarnation")? == Incarnation(0),
                        "spawn must begin incarnation zero",
                    )?;
                    self.empty_lifecycle_context(row)?;
                }
                self.incarnations.insert(node, Incarnation(0));
                self.lifetimes.insert(
                    node,
                    vec![Lifetime {
                        incarnation: Incarnation(0),
                        start_line: self.rows + 1,
                        end_line: None,
                    }],
                );
                self.claim_incarnations.insert(node, BTreeMap::new());
                self.nodes.insert(node, false);
                self.persistent.insert(node, Vec::new());
                self.chosen.insert(node, BTreeMap::new());
                if schema == time::SCHEMA {
                    self.owe_start(row, node)?;
                }
            }
            "crash" => {
                let node: NodeId = row.get("node")?;
                self.alive(node)?;
                let incarnation = self.incarnations[&node];
                if has_lives(schema) {
                    require(
                        row.get::<Incarnation>("incarnation")? == incarnation,
                        "crash does not end the live incarnation",
                    )?;
                    if let Some(cut) = row.get::<Option<CrashArm>>("cut")? {
                        require(
                            cut_due
                                && self.crash_arm == Some(cut)
                                && cut.node == node
                                && cut.incarnation == incarnation,
                            "crash does not match an armed completed-effect boundary",
                        )?;
                        let answer = &self.answers[&cut.input_id];
                        let abandoned = row.get::<Vec<DesireId>>("abandoned_desires")?;
                        require(
                            abandoned
                                .iter()
                                .copied()
                                .eq(answer.ids().skip(cut.completed_results)),
                            "crash does not abandon exactly the unattempted suffix",
                        )?;
                        require(
                            row.get::<Option<InputId>>("input_id")?
                                == (!abandoned.is_empty()).then_some(cut.input_id),
                            "crash misclassifies a completed or interrupted drain",
                        )?;
                        if !abandoned.is_empty() {
                            self.abandoned.insert(cut.input_id, abandoned);
                        }
                        self.active = None;
                        self.crash_arm = None;
                    } else {
                        require(
                            self.active.is_none() && self.step.is_none() && !cut_due,
                            "ordinary crash cannot end unfinished work or bypass an armed cut",
                        )?;
                        self.empty_lifecycle_context(row)?;
                    }
                }
                self.nodes.insert(node, true);
                self.clocks.remove(&node);
                self.lifetimes
                    .get_mut(&node)
                    .unwrap()
                    .last_mut()
                    .unwrap()
                    .end_line = Some(self.rows + 1);
                if let Some(step) = &mut self.step {
                    step.ticks.retain(|owed| *owed != (node, incarnation));
                }
            }
            "recover" => {
                let node: NodeId = row.get("node")?;
                require(
                    self.nodes.get(&node) == Some(&true),
                    "recovery requires a previously spawned crashed node",
                )?;
                if schema == 1 {
                    require(
                        row.get::<String>("model")? == "retained_state",
                        "honest recovery is outside this schema",
                    )?;
                    self.nodes.insert(node, false);
                } else {
                    require(self.step.is_none(), "recovery during an unfinished step")?;
                    self.empty_lifecycle_context(row)?;
                    let previous = self.incarnations[&node];
                    require(
                        row.get::<Incarnation>("previous_incarnation")? == previous,
                        "recovery predecessor differs from the ended incarnation",
                    )?;
                    require(
                        row.get::<String>("model")? == "reconstructed",
                        "incarnation custody requires reconstructed recovery",
                    )?;
                    let records = &self.persistent[&node];
                    require(
                        row.get::<usize>("save_count")? == records.len()
                            && row.get::<String>("save_prefix_sha256")?
                                == tape::save_prefix_hash(records),
                        "recovery borrowed a different durable prefix",
                    )?;
                    let incarnation = row.get::<Incarnation>("incarnation")?;
                    let reason = row.get::<Option<String>>("reason")?;
                    match row.get::<String>("outcome")?.as_str() {
                        "fulfilled" => {
                            let next = Incarnation(
                                previous.0.checked_add(1).ok_or("incarnation exhausted")?,
                            );
                            require(
                                incarnation == next && reason.is_none(),
                                "successful recovery did not start exactly the next incarnation",
                            )?;
                            self.nodes.insert(node, false);
                            self.incarnations.insert(node, next);
                            if schema == time::SCHEMA {
                                self.owe_start(row, node)?;
                            }
                            self.lifetimes.get_mut(&node).unwrap().push(Lifetime {
                                incarnation: next,
                                start_line: self.rows + 1,
                                end_line: None,
                            });
                        }
                        "failed" => require(
                            incarnation == previous
                                && reason.is_some()
                                && (schema != time::SCHEMA
                                    || row.get::<Option<u64>>("offset")?.is_none()),
                            "failed reconstruction consumed an incarnation or omitted its reason",
                        )?,
                        _ => return Err("unknown reconstruction outcome".into()),
                    }
                }
            }
            "pause" | "resume" => {
                let node: NodeId = row.get("node")?;
                let clock = self
                    .clocks
                    .get_mut(&node)
                    .ok_or("pause outside a live process")?;
                let paused = row.what == "pause";
                require(
                    self.step.is_none()
                        && row.get::<Incarnation>("incarnation")? == clock.incarnation
                        && clock.paused != paused,
                    "invalid process pause transition",
                )?;
                clock.paused = paused;
            }
            "partition" => {
                let from: NodeId = row.get("from")?;
                let to: NodeId = row.get("to")?;
                let until: u64 = row.get("until")?;
                require(from != to && until >= self.tick, "invalid partition")?;
                self.partitions.insert((from, to), until);
            }
            "external" => {
                let input = row.input()?;
                self.allocate_input(input.input_id())?;
                require(!self.paused(input.to()), "client admitted while paused")?;
                self.clients.insert(input.input_id(), input);
            }
            "dispatch" => {
                require(self.active.is_none(), "overlapping dispatch")?;
                let id: InputId = row.get("input_id")?;
                let node: NodeId = row.get("to")?;
                self.alive(node)?;
                require(
                    !self.input_lines.contains_key(&id),
                    "input dispatched twice",
                )?;
                if schema == time::SCHEMA {
                    let input = row.timed_input()?;
                    let clock = self.clocks.get(&node).ok_or("missing process clock")?;
                    require(
                        !clock.paused && input.observed_at == clock.observe(self.tick)?,
                        "dispatch violates local clock or pause",
                    )?;
                    self.timed_inputs.insert(id, input);
                }
                if row.why == "start" {
                    require(self.awaiting_start.take() == Some(node), "unexpected Start")?;
                    self.allocate_input(id)?;
                } else if row.why == "wake" {
                    require(
                        self.due_wakes().next() == Some(node),
                        "Wake without a due registration",
                    )?;
                    self.clocks.get_mut(&node).unwrap().registration = None;
                    self.allocate_input(id)?;
                } else {
                    let input = row.input()?;
                    match &input {
                        Input::Client { input_id, .. } => {
                            require(
                                self.clients.remove(input_id).as_ref() == Some(&input),
                                "client dispatch differs from external input",
                            )?;
                        }
                        Input::Message { envelope, .. } => {
                            require(
                                self.arrived.remove(&envelope.message_id).as_ref()
                                    == Some(envelope),
                                "dispatch without matching arrival",
                            )?;
                            self.allocate_input(input.input_id())?;
                            self.history
                                .get_mut(&envelope.message_id)
                                .unwrap()
                                .push((self.rows + 1, "dispatched".into()));
                        }
                        Input::Tick { .. } => {
                            let interval = self.header.as_ref().unwrap().world.tick_interval;
                            require(
                                interval > 0 && self.tick > 0 && self.tick.is_multiple_of(interval),
                                "tick outside configured policy",
                            )?;
                            let step = self.step.as_mut().ok_or("tick dispatch outside a step")?;
                            require(
                                step.ready.is_empty()
                                    && step.ticks.front()
                                        == Some(&(node, self.incarnations[&node])),
                                "tick dispatch does not match step policy",
                            )?;
                            step.ticks.pop_front();
                            self.allocate_input(input.input_id())?;
                        }
                    }
                    if schema != time::SCHEMA {
                        self.inputs.insert(id, input);
                    }
                }
                self.input_lines.insert(id, self.rows + 1);
                self.answers.insert(
                    id,
                    Answer {
                        node,
                        incarnation: self.incarnations[&node],
                        input_id: id,
                        desires: Vec::new(),
                        schedule: None,
                        closed: false,
                    },
                );
                self.active = Some(Drain {
                    input_id: id,
                    next: 0,
                    attempt: None,
                });
            }
            "desire" => {
                let active = self.active.as_ref().ok_or("desire without dispatch")?;
                let answer = self.answers.get_mut(&active.input_id).unwrap();
                require(!answer.closed, "desire after answer close")?;
                require(
                    row.get::<NodeId>("node")? == answer.node
                        && row.get::<InputId>("parent_input_id")? == answer.input_id,
                    "desire ancestry mismatch",
                )?;
                let id: DesireId = row.get("desire_id")?;
                require(
                    id.0 == self.next_desire,
                    "desire identity is not consecutive",
                )?;
                self.next_desire += 1;
                require(
                    answer.schedule.is_none(),
                    "schedule must be the last desire",
                )?;
                match row.effect()? {
                    Effect::Protocol(desire) => answer.desires.push((id, desire)),
                    Effect::Schedule(s) => answer.schedule = Some((id, s)),
                }
            }
            "close" => {
                let active = self.active.as_ref().ok_or("close without dispatch")?;
                let answer = self.answers.get_mut(&active.input_id).unwrap();
                require(!answer.closed, "answer closed twice")?;
                require(
                    row.get::<NodeId>("node")? == answer.node
                        && row.get::<InputId>("input_id")? == answer.input_id,
                    "close ancestry mismatch",
                )?;
                require(
                    row.get::<u64>("count")? == answer.count() as u64,
                    "answer count mismatch",
                )?;
                answer.closed = true;
                if answer.count() == 0 {
                    self.active = None;
                }
            }
            "attempt" => {
                self.effect_matches(row)?;
                let active = self.active.as_mut().unwrap();
                require(active.attempt.is_none(), "overlapping effect attempts")?;
                let id: DesireId = row.get("desire_id")?;
                active.attempt = Some(id);
                if row.why == "send" {
                    let message: MessageId = row.get("message_id")?;
                    require(
                        message.0 == self.next_message,
                        "message identity is not consecutive",
                    )?;
                    self.next_message += 1;
                    self.message_incarnations.insert(
                        message,
                        self.incarnations[&self.answers[&active.input_id].node],
                    );
                    self.history
                        .insert(message, vec![(self.rows + 1, "attempted".into())]);
                }
            }
            "result" => {
                self.effect_matches(row)?;
                let active = self.active.as_ref().unwrap();
                require(
                    active.attempt == Some(row.get("desire_id")?),
                    "result without matching attempt",
                )?;
                let node: NodeId = row.get("node")?;
                let outcome: String = row.get("outcome")?;
                let reason: Option<String> = row.get("reason")?;
                let effect = row.effect()?;
                let refused = if let Effect::Schedule(s) = &effect {
                    let observed = self.timed_inputs[&active.input_id].observed_at;
                    s.deadline
                        .filter(|&deadline| deadline <= observed)
                        .map(|_| "non_future_deadline".to_owned())
                } else if let Effect::Protocol(Desire::Commit { slot, ref entry }) = effect {
                    if has_lives(schema) {
                        let (classification, refused) = classify_claim(
                            &self.chosen,
                            &self.claim_incarnations,
                            node,
                            self.incarnations[&node],
                            slot,
                            entry,
                        );
                        require(
                            row.get::<String>("classification")? == classification,
                            "claim classification contradicts incarnation history",
                        )?;
                        refused
                    } else {
                        agreement_refusal(&self.chosen, node, slot, entry)
                    }
                } else {
                    None
                };
                require(
                    reason == refused
                        && outcome
                            == if refused.is_some() {
                                "refused"
                            } else {
                                "fulfilled"
                            },
                    "effect result contradicts world admission rules",
                )?;
                if refused.is_none() {
                    match effect {
                        Effect::Schedule(s) => {
                            self.clocks.get_mut(&node).unwrap().registration = s.deadline
                        }
                        Effect::Protocol(Desire::Save { record }) => {
                            self.persistent.get_mut(&node).unwrap().push(record)
                        }
                        Effect::Protocol(Desire::Commit { slot, entry }) => {
                            self.chosen.get_mut(&node).unwrap().insert(slot, entry);
                            self.claim_incarnations
                                .get_mut(&node)
                                .unwrap()
                                .insert(slot, self.incarnations[&node]);
                        }
                        Effect::Protocol(Desire::Send { .. }) => {
                            let envelope = row.send_envelope()?;
                            let history = self
                                .history
                                .get(&envelope.message_id)
                                .ok_or("send result without message attempt")?;
                            require(
                                history.last().map(|v| v.1.as_str()) == Some("attempted"),
                                "message already has a result",
                            )?;
                            // The sole open Send owns the most recently assigned identity.
                            require(
                                envelope.message_id.0 + 1 == self.next_message,
                                "result changed attempted message identity",
                            )?;
                            let delay: u64 = row.get("delay")?;
                            let config = &self.header.as_ref().unwrap().world;
                            require(
                                delay >= config.base_latency
                                    && delay <= config.base_latency + config.jitter,
                                "delay outside configured range",
                            )?;
                            require(
                                envelope.send_tick == self.tick
                                    && self.tick.checked_add(delay) == Some(envelope.deliver_tick),
                                "schedule does not match latency choice",
                            )?;
                            self.history
                                .get_mut(&envelope.message_id)
                                .unwrap()
                                .push((self.rows + 1, "scheduled".into()));
                            self.pending.push(envelope);
                        }
                    }
                }
                self.effects += 1;
                let active = self.active.as_mut().unwrap();
                active.next += 1;
                active.attempt = None;
                if let Some(reason) = refused {
                    self.stopped = Some(reason);
                } else if active.next == self.answers[&active.input_id].count() {
                    self.active = None;
                }
            }
            "arrive" | "drop" if row.why == "message" => {
                let envelope = row.envelope()?;
                let step = self
                    .step
                    .as_mut()
                    .ok_or("network crossing outside a step")?;
                require(
                    step.ready.front() == Some(&envelope.message_id),
                    "network crossing is not the earliest frozen ready envelope",
                )?;
                step.ready.pop_front();
                let index = self
                    .pending
                    .iter()
                    .position(|m| m.message_id == envelope.message_id)
                    .ok_or("network event without queued message")?;
                require(
                    self.pending[index] == envelope,
                    "network witness changed envelope",
                )?;
                require(
                    envelope.send_tick < self.tick && envelope.deliver_tick <= self.tick,
                    "message crossed before it was deliverable",
                )?;
                require(!self.blocked(&envelope), "partitioned message crossed")?;
                if row.what == "arrive" {
                    self.alive(envelope.to)?;
                    self.arrived.insert(envelope.message_id, envelope.clone());
                } else {
                    require(
                        row.get::<String>("reason")?
                            == self
                                .unavailable(envelope.to)
                                .ok_or("drop of available recipient")?,
                        "incorrect drop reason",
                    )?;
                }
                self.pending.remove(index);
                self.history.get_mut(&envelope.message_id).unwrap().push((
                    self.rows + 1,
                    if row.what == "arrive" {
                        "arrived"
                    } else {
                        "dropped"
                    }
                    .into(),
                ));
            }
            "drop" if row.why == "client" => {
                let input = row.input()?;
                require(
                    self.clients.remove(&input.input_id()).as_ref() == Some(&input),
                    "client drop without matching external input",
                )?;
                require(
                    row.get::<String>("reason")?
                        == self
                            .unavailable(input.to())
                            .ok_or("client drop of available node")?,
                    "incorrect client-drop reason",
                )?;
            }
            "deadlock" => {
                let elapsed: u64 = row.get("ticks_since_progress")?;
                require(
                    self.no_progress_due == Some(elapsed),
                    "no-progress observation contradicts distinct-slot progress",
                )?;
                self.no_progress_due = None;
            }
            "finalize" => {
                let reason: String = row.get("reason")?;
                require(
                    matches!(
                        reason.as_str(),
                        "horizon" | "refused" | "no_progress" | "interrupted"
                    ),
                    "unknown finalization reason",
                )?;
                if reason == "refused" {
                    require(
                        self.stopped.is_some(),
                        "refused finalization without refusal",
                    )?;
                }
                if self.stopped.is_some() {
                    require(
                        reason == "refused",
                        "finalization must name the witnessed refusal",
                    )?;
                }
                if reason == "no_progress" {
                    require(
                        self.last_event == "deadlock",
                        "no-progress finalization without its observation",
                    )?;
                }
                if reason == "horizon" || reason == "no_progress" {
                    require(
                        self.active.is_none()
                            && self.clients.is_empty()
                            && self.arrived.is_empty()
                            && self.step.is_none()
                            && self.awaiting_start.is_none()
                            && !cut_due
                            && self.no_progress_due.is_none(),
                        "ordinary finalization during unfinished local work",
                    )?;
                }
                require(
                    row.value("account")?
                        == serde_json::to_value(self.account()).map_err(|e| e.to_string())?,
                    "terminal account disagrees with witnessed prefix",
                )?;
                self.finalized = true;
            }
            _ => return Err("unhandled event variant".into()),
        }
        Ok(())
    }
    fn owe_start(&mut self, row: &Event, node: NodeId) -> Result<()> {
        let clock = Clock::new(self.incarnations[&node], row.get("offset")?);
        clock.observe(self.tick)?;
        self.clocks.insert(node, clock);
        self.awaiting_start = Some(node);
        Ok(())
    }

    fn paused(&self, node: NodeId) -> bool {
        self.clocks.get(&node).is_some_and(|clock| clock.paused)
    }

    // Do not snapshot at advance: even the last ready message or the final
    // completed-effect cut can still supersede an otherwise due registration.
    fn due_wakes(&self) -> impl Iterator<Item = NodeId> + '_ {
        let selecting = self.step.as_ref().is_some_and(|step| step.ready.is_empty())
            && self.active.is_none()
            && self.arrived.is_empty()
            && self.clients.is_empty()
            && self.stopped.is_none()
            && !self.cut_due();
        self.clocks
            .iter()
            .filter_map(move |(&node, clock)| (selecting && clock.due(self.tick)).then_some(node))
    }

    /// A client reserves an id at admission. Only its dispatch or drop can
    /// settle whether the arm missed. Never move the arm to another input.
    pub fn overtaken_arm(&self) -> Option<CrashArm> {
        let arm = self.crash_arm?;
        if arm.input_id.0 >= self.next_input || self.clients.contains_key(&arm.input_id) {
            return None;
        }
        let matched = self
            .answers
            .get(&arm.input_id)
            .is_some_and(|answer| answer.node == arm.node && answer.incarnation == arm.incarnation);
        (!matched).then_some(arm)
    }

    fn armed_answer(&self) -> Option<(CrashArm, &Answer)> {
        let arm = self.crash_arm?;
        let answer = self.answers.get(&arm.input_id)?;
        (answer.closed && answer.node == arm.node && answer.incarnation == arm.incarnation)
            .then_some((arm, answer))
    }
    fn cut_due(&self) -> bool {
        if self.stopped.is_some() {
            return false;
        }
        let Some((arm, answer)) = self.armed_answer() else {
            return false;
        };
        match &self.active {
            Some(active) => {
                active.input_id == arm.input_id
                    && active.attempt.is_none()
                    && active.next == arm.completed_results
            }
            None => arm.completed_results == answer.count(),
        }
    }
    fn finish_step(&mut self) {
        if self.finalized
            || self.stopped.is_some()
            || self.active.is_some()
            || !self.arrived.is_empty()
            || !self.clients.is_empty()
        {
            return;
        }
        if self
            .step
            .as_ref()
            .is_some_and(|s| s.ready.is_empty() && s.ticks.is_empty())
        {
            if self.header.as_ref().unwrap().schema == time::SCHEMA {
                if !self.cut_due() && self.due_wakes().next().is_none() {
                    self.step = None;
                }
                return;
            }
            self.step = None;
            let count = self
                .chosen
                .values()
                .flat_map(|log| log.keys().copied())
                .collect::<BTreeSet<_>>()
                .len();
            if count > self.chosen_count {
                self.chosen_count = count;
                self.last_progress = self.tick;
            } else {
                let elapsed = self.tick - self.last_progress;
                if elapsed > self.header.as_ref().unwrap().world.deadlock_threshold {
                    self.no_progress_due = Some(elapsed);
                }
            }
        }
    }
    fn empty_lifecycle_context(&self, row: &Event) -> Result<()> {
        require(
            row.get::<Option<InputId>>("input_id")?.is_none()
                && row.get::<Vec<DesireId>>("abandoned_desires")?.is_empty(),
            "between-turn lifecycle operation claims an active answer",
        )
    }
    fn allocate_input(&mut self, id: InputId) -> Result<()> {
        require(id.0 == self.next_input, "input identity is not consecutive")?;
        self.next_input += 1;
        Ok(())
    }
    fn alive(&self, node: NodeId) -> Result<()> {
        require(
            self.nodes.get(&node) == Some(&false),
            "dispatch or arrival to unavailable node",
        )
    }
    fn unavailable(&self, node: NodeId) -> Option<&'static str> {
        match self.nodes.get(&node) {
            None => Some("missing_recipient"),
            Some(true) => Some("crashed_recipient"),
            Some(false) => None,
        }
    }
    fn effect_matches(&self, row: &Event) -> Result<()> {
        let active = self
            .active
            .as_ref()
            .ok_or("effect without a closed answer")?;
        let answer = &self.answers[&active.input_id];
        require(answer.closed, "effect before answer close")?;
        if has_lives(self.header.as_ref().unwrap().schema) {
            require(
                row.get::<Incarnation>("incarnation")? == answer.incarnation,
                "effect incarnation differs from its answer",
            )?;
        }
        require(
            row.get::<NodeId>("node")? == answer.node
                && row.get::<InputId>("parent_input_id")? == answer.input_id
                && answer.matches(active.next, row.get("desire_id")?, row.effect()?),
            "effect differs from next returned desire",
        )
    }
    fn blocked(&self, e: &Envelope) -> bool {
        self.partitions
            .get(&(e.from, e.to))
            .is_some_and(|until| *until > self.tick)
    }
    pub fn effective_partitions(&self) -> BTreeMap<(NodeId, NodeId), u64> {
        self.partitions
            .iter()
            .filter(|(_, until)| **until > self.tick)
            .map(|(k, v)| (*k, *v))
            .collect()
    }
    pub fn account(&self) -> Account {
        let mut unreached = Vec::new();
        let mut open = Vec::new();
        if let Some(active) = &self.active {
            let answer = &self.answers[&active.input_id];
            if let Some(id) = active.attempt {
                open.push(id);
            }
            unreached.extend(
                answer
                    .ids()
                    .skip(active.next + usize::from(active.attempt.is_some())),
            );
        }
        Account {
            active_input: self.active.as_ref().map(|a| a.input_id),
            unreached_desires: unreached,
            open_attempts: open,
            queued: self
                .pending
                .iter()
                .map(|e| Pending {
                    message_id: e.message_id,
                    status: if self.blocked(e) {
                        "blocked"
                    } else {
                        "pending"
                    }
                    .into(),
                    blocked_until: self
                        .partitions
                        .get(&(e.from, e.to))
                        .copied()
                        .filter(|t| *t > self.tick),
                })
                .collect(),
            arrived: self.arrived.keys().copied().collect(),
            clients: self.clients.keys().copied().collect(),
            due_messages: self
                .step
                .as_ref()
                .map(|s| s.ready.iter().copied().collect())
                .unwrap_or_default(),
            due_ticks: self
                .step
                .as_ref()
                .map(|s| s.ticks.iter().map(|(node, _)| *node).collect())
                .unwrap_or_default(),
            no_progress_due: self.no_progress_due,
            crash_arm: self.crash_arm,
            time: self
                .header
                .as_ref()
                .filter(|h| h.schema == time::SCHEMA)
                .map(|_| TimeAccount {
                    clocks: self.clocks.clone(),
                    awaiting_start: self.awaiting_start,
                    due_wakes: self.due_wakes().collect(),
                }),
        }
    }
    pub fn tail(&self) -> &'static str {
        if self.header.is_none() {
            "empty"
        } else if self.finalized {
            "finalized"
        } else if self.stopped.is_some() {
            "refused"
        } else if self.awaiting_start.is_some() {
            "awaiting_start"
        } else if self
            .header
            .as_ref()
            .is_some_and(|h| h.schema == time::SCHEMA)
            && self.cut_due()
        {
            "awaiting_crash"
        } else if let Some(active) = &self.active {
            let answer = &self.answers[&active.input_id];
            if !answer.closed {
                if answer.count() == 0 {
                    "open_invocation"
                } else {
                    "partial_answer"
                }
            } else if active.attempt.is_some() {
                "open_effect"
            } else {
                "interrupted_drain"
            }
        } else if self.no_progress_due.is_some() {
            "awaiting_no_progress"
        } else if !self.clients.is_empty() || !self.arrived.is_empty() || self.step.is_some() {
            "awaiting_dispatch"
        } else {
            "between_turns"
        }
    }
    pub fn summary(&self) -> Value {
        let mut summary = json!({"rows":self.rows,"tick":self.tick,"tail":self.tail(),"persistent":self.persistent,"chosen":self.chosen,"account":self.account(),"effects":self.effects});
        if self
            .header
            .as_ref()
            .is_some_and(|header| has_lives(header.schema))
        {
            summary["incarnations"] = json!(self.incarnations);
            summary["lifetimes"] = json!(self.lifetimes);
            summary["message_incarnations"] = json!(self.message_incarnations);
            summary["claim_incarnations"] = json!(self.claim_incarnations);
            summary["abandoned"] = json!(self.abandoned);
        }
        if self
            .header
            .as_ref()
            .is_some_and(|h| h.schema == time::SCHEMA)
            && let Some(arm) = self.overtaken_arm()
        {
            summary["overtaken_arm"] = json!(arm);
        }
        if let Some(line) = self.interval {
            summary["interval_line"] = json!(line);
        }
        summary
    }
}
fn require(test: bool, message: &str) -> Result<()> {
    if test { Ok(()) } else { Err(message.into()) }
}
fn hex(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Claim policy remains the slice-1 policy. Honest recovery must revisit the
/// identical-claim case; retained-memory resumption does not resolve it.
pub fn agreement_refusal(
    chosen: &BTreeMap<NodeId, BTreeMap<Slot, Value>>,
    node: NodeId,
    slot: Slot,
    entry: &Value,
) -> Option<String> {
    if let Some(previous) = chosen.get(&node).and_then(|log| log.get(&slot)) {
        return Some(
            if previous == entry {
                "duplicate_commit"
            } else {
                "self_split_brain"
            }
            .into(),
        );
    }
    if chosen
        .iter()
        .any(|(other, log)| *other != node && log.get(&slot).is_some_and(|v| v != entry))
    {
        return Some("split_brain".into());
    }
    None
}

pub fn classify_claim(
    chosen: &BTreeMap<NodeId, BTreeMap<Slot, Value>>,
    incarnations: &BTreeMap<NodeId, BTreeMap<Slot, Incarnation>>,
    node: NodeId,
    incarnation: Incarnation,
    slot: Slot,
    entry: &Value,
) -> (&'static str, Option<String>) {
    if let Some(previous) = chosen.get(&node).and_then(|log| log.get(&slot)) {
        if previous != entry {
            return ("conflict", Some("self_split_brain".into()));
        }
        if incarnations.get(&node).and_then(|log| log.get(&slot)) == Some(&incarnation) {
            return ("duplicate", Some("duplicate_commit".into()));
        }
        return ("relearning", None);
    }
    if chosen
        .iter()
        .any(|(other, log)| *other != node && log.get(&slot).is_some_and(|v| v != entry))
    {
        return ("conflict", Some("split_brain".into()));
    }
    ("first_claim", None)
}
