use crate::projection::{Projection, agreement_refusal, classify_claim};
use crate::tape::{self, Effect, Event, Header, Recorder, has_lives};
use crate::time::{self, Clock, Start};
use crate::{
    CrashArm, Desire, DesireId, Envelope, Incarnation, Input, InputId, MessageId, Node, NodeId,
    Process, Result, Slot,
};
use rand::{Rng, SeedableRng, rngs::StdRng};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
};

type Factory = dyn FnMut(&tape::NodeSpec, &[Value]) -> Result<Process>;

pub struct Simulator {
    header: Header,
    recorder: Recorder,
    nodes: BTreeMap<NodeId, Option<Process>>,
    clocks: BTreeMap<NodeId, Clock>,
    incarnations: BTreeMap<NodeId, Incarnation>,
    factory: Box<Factory>,
    message_incarnations: BTreeMap<MessageId, Incarnation>,
    claim_incarnations: BTreeMap<NodeId, BTreeMap<Slot, Incarnation>>,
    crash_arm: Option<CrashArm>,
    persistent: BTreeMap<NodeId, Vec<Value>>,
    chosen: BTreeMap<NodeId, BTreeMap<Slot, Value>>,
    pending: Vec<Envelope>,
    arrived: BTreeMap<MessageId, Envelope>,
    partitions: BTreeMap<(NodeId, NodeId), u64>,
    rng: StdRng,
    tick: u64,
    next_input: u64,
    next_desire: u64,
    next_message: u64,
    last_progress: u64,
    chosen_count: usize,
    turn_open: bool,
    stepping: bool,
    stopped: bool,
    finalized: bool,
}
impl Simulator {
    pub fn new(
        header: Header,
        output: Box<dyn Write>,
        mut factory: impl FnMut(&tape::NodeSpec, &[Value]) -> Result<Box<dyn Node>> + 'static,
    ) -> Result<Self> {
        if header.schema == time::SCHEMA {
            return Err("recorded time requires a timed factory".into());
        }
        Self::build(
            header,
            output,
            Box::new(move |spec, records| factory(spec, records).map(Process::Legacy)),
        )
    }

    pub fn timed(
        header: Header,
        output: Box<dyn Write>,
        mut factory: impl FnMut(&tape::NodeSpec, &[Value]) -> Result<Box<dyn time::Node>> + 'static,
    ) -> Result<Self> {
        if header.schema != time::SCHEMA {
            return Err("timed factory requires recorded time".into());
        }
        Self::build(
            header,
            output,
            Box::new(move |spec, records| factory(spec, records).map(Process::Timed)),
        )
    }

    fn build(header: Header, output: Box<dyn Write>, factory: Box<Factory>) -> Result<Self> {
        let row = Event::new(
            0,
            "bench".into(),
            "header",
            "configuration",
            serde_json::to_value(&header).map_err(|e| e.to_string())?,
        );
        Projection::from_rows(std::slice::from_ref(&row))?;
        let mut recorder = Recorder::new(output);
        recorder.append(row)?;
        let rng = StdRng::seed_from_u64(header.seed);
        Ok(Self {
            header,
            recorder,
            nodes: BTreeMap::new(),
            incarnations: BTreeMap::new(),
            factory,
            clocks: BTreeMap::new(),
            message_incarnations: BTreeMap::new(),
            claim_incarnations: BTreeMap::new(),
            crash_arm: None,
            persistent: BTreeMap::new(),
            chosen: BTreeMap::new(),
            pending: Vec::new(),
            arrived: BTreeMap::new(),
            partitions: BTreeMap::new(),
            rng,
            tick: 0,
            next_input: 0,
            next_desire: 0,
            next_message: 0,
            last_progress: 0,
            chosen_count: 0,
            turn_open: false,
            stepping: false,
            stopped: false,
            finalized: false,
        })
    }
    pub fn rows(&self) -> &[Event] {
        self.recorder.rows()
    }
    pub fn tick(&self) -> u64 {
        self.tick
    }
    pub fn persistent(&self) -> &BTreeMap<NodeId, Vec<Value>> {
        &self.persistent
    }
    pub fn chosen(&self) -> &BTreeMap<NodeId, BTreeMap<Slot, Value>> {
        &self.chosen
    }
    pub fn pending(&self) -> &[Envelope] {
        &self.pending
    }
    pub fn next_input_id(&self) -> InputId {
        InputId(self.next_input)
    }
    pub fn live_incarnation(&self, node: NodeId) -> Option<Incarnation> {
        self.nodes
            .get(&node)
            .and_then(|live| live.as_ref())
            .map(|_| self.incarnations[&node])
    }
    pub fn crash_arm(&self) -> Option<CrashArm> {
        self.crash_arm
    }
    pub fn arm_crash(
        &mut self,
        node: NodeId,
        input_id: InputId,
        completed_results: usize,
    ) -> Result<()> {
        self.running()?;
        if !has_lives(self.header.schema) || self.stepping {
            return Err("crash arms require incarnation custody and a completed step".into());
        }
        if self.crash_arm.is_some() || input_id.0 < self.next_input {
            return Err("crash arm is already pending or names a past input".into());
        }
        let incarnation = self
            .live_incarnation(node)
            .ok_or("crash arm requires a live process")?;
        let arm = CrashArm {
            node,
            incarnation,
            input_id,
            completed_results,
        };
        self.record("bench".into(), "arm_crash", "completed_effects", json!(arm))?;
        self.crash_arm = Some(arm);
        Ok(())
    }
    fn stamp_process(&self, node: NodeId, fields: &mut Value) {
        if has_lives(self.header.schema) {
            fields["incarnation"] = json!(self.incarnations[&node]);
        }
    }
    pub fn effective_partitions(&self) -> BTreeMap<(NodeId, NodeId), u64> {
        self.partitions
            .iter()
            .filter(|(_, until)| **until > self.tick)
            .map(|(k, v)| (*k, *v))
            .collect()
    }
    fn running(&self) -> Result<()> {
        if self.finalized || self.stopped || self.turn_open {
            Err("world is finalized, stopped, or has an unfinished turn".into())
        } else {
            Ok(())
        }
    }
    fn record(&mut self, who: String, what: &str, why: &str, fields: Value) -> Result<()> {
        self.recorder
            .append(Event::new(self.tick, who, what, why, fields))
    }
    pub fn spawn(&mut self, node: NodeId) -> Result<()> {
        self.spawn_with(node, Start::default())
    }

    fn check_start(&self, start: Start) -> Result<()> {
        self.running()?;
        if self.header.schema != time::SCHEMA && (start.offset != 0 || start.cut.is_some()) {
            return Err("Start controls require recorded time".into());
        }
        if start.cut.is_some() && self.crash_arm.is_some() {
            return Err("crash arm already pending".into());
        }
        self.tick
            .checked_add(start.offset)
            .ok_or("local time overflow")?;
        Ok(())
    }

    pub fn spawn_with(&mut self, node: NodeId, start: Start) -> Result<()> {
        self.check_start(start)?;
        if self.stepping || self.nodes.contains_key(&node) {
            return Err("spawn requires an unused configured identity between steps".into());
        }
        let spec = self
            .header
            .nodes
            .iter()
            .find(|spec| spec.node == node)
            .ok_or("spawn outside configured topology")?;
        let inhabitant = (self.factory)(spec, &[])?;
        let mut fields = if has_lives(self.header.schema) {
            json!({"node":node,"incarnation":Incarnation(0),"input_id":null,"abandoned_desires":[]})
        } else {
            json!({"node":node})
        };
        if self.header.schema == time::SCHEMA {
            fields["offset"] = json!(start.offset);
        }
        self.record("bench".into(), "spawn", "node", fields)?;
        self.nodes.insert(node, Some(inhabitant));
        self.incarnations.insert(node, Incarnation(0));
        self.persistent.insert(node, Vec::new());
        self.chosen.insert(node, BTreeMap::new());
        self.claim_incarnations.insert(node, BTreeMap::new());
        self.start(node, start)
    }

    fn start(&mut self, node: NodeId, start: Start) -> Result<()> {
        if self.header.schema != time::SCHEMA {
            return Ok(());
        }
        self.clocks
            .insert(node, Clock::new(self.incarnations[&node], start.offset));
        if let Some(count) = start.cut {
            self.arm_crash(node, self.next_input_id(), count)?;
        }
        self.time_turn(node, "start")
    }
    pub fn spawn_all(&mut self) -> Result<()> {
        for index in 0..self.header.nodes.len() {
            self.spawn(self.header.nodes[index].node)?;
        }
        Ok(())
    }
    pub fn crash(&mut self, node: NodeId) -> Result<()> {
        self.running()?;
        if self.stepping {
            return Err("ordinary crash requires a completed step".into());
        }
        self.end_lifetime(node, None, Vec::new(), None)
    }
    fn end_lifetime(
        &mut self,
        node: NodeId,
        input_id: Option<InputId>,
        abandoned_desires: Vec<DesireId>,
        cut: Option<CrashArm>,
    ) -> Result<()> {
        let incarnation = self
            .live_incarnation(node)
            .ok_or("cannot crash absent or crashed node")?;
        let fields = if has_lives(self.header.schema) {
            json!({"node":node,"incarnation":incarnation,"input_id":input_id,"abandoned_desires":abandoned_desires,"cut":cut})
        } else {
            json!({"node":node})
        };
        self.record("bench".into(), "crash", "node", fields)?;
        self.nodes.get_mut(&node).unwrap().take();
        self.clocks.remove(&node);
        Ok(())
    }
    pub fn recover(&mut self, node: NodeId) -> Result<()> {
        self.recover_with(node, Start::default())
    }

    pub fn recover_with(&mut self, node: NodeId, start: Start) -> Result<()> {
        self.check_start(start)?;
        if !has_lives(self.header.schema) {
            return Err("retained-state recovery is historical only".into());
        }
        if self.stepping {
            return Err("recovery requires a completed step".into());
        }
        match self.nodes.get(&node) {
            None => return Err("cannot recover absent node".into()),
            Some(Some(_)) => return Err("cannot recover a live node".into()),
            Some(None) => {}
        }
        let previous = self.incarnations[&node];
        let next = Incarnation(previous.0.checked_add(1).ok_or("incarnation exhausted")?);
        let spec = self
            .header
            .nodes
            .iter()
            .find(|spec| spec.node == node)
            .unwrap();
        let records = &self.persistent[&node];
        let count = records.len();
        let prefix = tape::save_prefix_hash(records);
        let result = (self.factory)(spec, records);
        let (incarnation, outcome, reason) = match &result {
            Ok(_) => (next, "fulfilled", None),
            Err(error) => (previous, "failed", Some(error.as_str())),
        };
        let mut fields = json!({
            "node":node,"incarnation":incarnation,"previous_incarnation":previous,
            "model":"reconstructed","outcome":outcome,"reason":reason,
            "save_count":count,"save_prefix_sha256":prefix,"input_id":null,"abandoned_desires":[]
        });
        if self.header.schema == time::SCHEMA {
            fields["offset"] = json!(result.is_ok().then_some(start.offset));
        }
        self.record("bench".into(), "recover", "node", fields)?;
        match result {
            Ok(inhabitant) => {
                self.nodes.insert(node, Some(inhabitant));
                self.incarnations.insert(node, next);
                self.start(node, start)
            }
            Err(error) => Err(error),
        }
    }
    pub fn pause(&mut self, node: NodeId) -> Result<()> {
        self.set_pause(node, true)
    }

    pub fn resume(&mut self, node: NodeId) -> Result<()> {
        self.set_pause(node, false)
    }

    fn set_pause(&mut self, node: NodeId, paused: bool) -> Result<()> {
        self.running()?;
        let clock = self
            .clocks
            .get(&node)
            .ok_or("pause requires a live timed process")?;
        if self.stepping || clock.paused == paused {
            return Err("invalid pause transition".into());
        }
        let what = if paused { "pause" } else { "resume" };
        self.record(
            "bench".into(),
            what,
            "node",
            json!({"node":node,"incarnation":clock.incarnation}),
        )?;
        self.clocks.get_mut(&node).unwrap().paused = paused;
        Ok(())
    }

    fn paused(&self, node: NodeId) -> bool {
        self.clocks.get(&node).is_some_and(|clock| clock.paused)
    }

    /// Bind the opening boundary, not a protocol claim. Validate before
    /// recording so a rejected marker changes neither the tape nor an id.
    pub fn open_interval(&mut self, case_sha256: &str) -> Result<()> {
        self.running()?;
        let mut row = Event::new(
            self.tick,
            "bench".into(),
            "interval",
            "open",
            json!({"case_sha256":case_sha256}),
        );
        row.seq = self.rows().len() as u64;
        self.check_projection()?.apply(&row)?;
        self.recorder.append(row)
    }

    pub fn partition(&mut self, from: NodeId, to: NodeId, duration: u64) -> Result<()> {
        self.running()?;
        if from == to {
            return Err("a node cannot be partitioned from itself".into());
        }
        let until = self
            .tick
            .checked_add(duration)
            .ok_or("partition time overflow")?;
        self.record(
            "bench".into(),
            "partition",
            "message",
            json!({"from":from,"to":to,"until":until}),
        )?;
        self.partitions.insert((from, to), until);
        Ok(())
    }
    fn input_id(&mut self) -> InputId {
        let id = InputId(self.next_input);
        self.next_input += 1;
        id
    }
    fn unavailable(&self, node: NodeId) -> Option<&'static str> {
        match self.nodes.get(&node) {
            None => Some("missing_recipient"),
            Some(None) => Some("crashed_recipient"),
            _ => None,
        }
    }
    pub fn client_message<T: Serialize>(&mut self, to: NodeId, message: T) -> Result<()> {
        self.running()?;
        if self.paused(to) {
            return Err("client refused before admission to a paused process".into());
        }
        let payload = serde_json::to_value(message).map_err(|e| e.to_string())?;
        let input = Input::Client {
            input_id: self.input_id(),
            to,
            payload,
        };
        let (_, mut fields) = tape::input_fields(&input);
        self.record("bench".into(), "external", "client", fields.clone())?;
        if let Some(reason) = self.unavailable(to) {
            fields["reason"] = json!(reason);
            self.record("bench".into(), "drop", "client", fields)
        } else {
            self.deliver(input)
        }
    }
    pub fn step(&mut self) -> Result<bool> {
        self.running()?;
        let next = self.tick.checked_add(1).ok_or("clock overflow")?;
        for clock in self.clocks.values() {
            clock.observe(next)?;
        }
        self.recorder.append(Event::new(
            next,
            "bench".into(),
            "advance",
            "tick",
            json!({}),
        ))?;
        self.tick = next;
        self.stepping = true;
        let due_ticks: Vec<_> = if self.header.world.tick_interval > 0
            && self.tick.is_multiple_of(self.header.world.tick_interval)
        {
            self.nodes
                .keys()
                .filter_map(|&node| self.live_incarnation(node).map(|inc| (node, inc)))
                .collect()
        } else {
            Vec::new()
        };
        // Freeze readiness at the start of the tick, preserving queue order.
        // A zero-latency send from a turn below waits until the following tick.
        let ready: Vec<MessageId> = self
            .pending
            .iter()
            .filter(|e| {
                !self.paused(e.to)
                    && e.deliver_tick <= self.tick
                    && self
                        .partitions
                        .get(&(e.from, e.to))
                        .is_none_or(|until| *until <= self.tick)
            })
            .map(|e| e.message_id)
            .collect();
        for id in ready {
            let index = self
                .pending
                .iter()
                .position(|e| e.message_id == id)
                .unwrap();
            let envelope = self.pending[index].clone();
            let mut fields = tape::envelope_fields(&envelope);
            if has_lives(self.header.schema) {
                fields["from_incarnation"] = json!(self.message_incarnations[&id]);
            }
            if let Some(reason) = self.unavailable(envelope.to) {
                fields["reason"] = json!(reason);
                self.record("bench".into(), "drop", "message", fields)?;
                self.pending.remove(index);
            } else {
                if has_lives(self.header.schema) {
                    fields["to_incarnation"] = json!(self.incarnations[&envelope.to]);
                }
                self.record("bench".into(), "arrive", "message", fields)?;
                self.pending.remove(index);
                self.arrived.insert(id, envelope.clone());
                let input = Input::Message {
                    input_id: self.input_id(),
                    envelope: envelope.clone(),
                };
                self.deliver(input)?;
            }
            if self
                .partitions
                .get(&(envelope.from, envelope.to))
                .is_some_and(|until| *until <= self.tick)
            {
                self.partitions.remove(&(envelope.from, envelope.to));
            }
        }
        if self.header.schema == time::SCHEMA {
            // Only the registrations still due after the message turns count.
            let due: Vec<_> = self
                .clocks
                .iter()
                .filter(|(_, clock)| clock.due(self.tick))
                .map(|(&node, clock)| (node, clock.incarnation))
                .collect();
            for (node, life) in due {
                if self.live_incarnation(node) == Some(life) {
                    self.time_turn(node, "wake")?;
                }
            }
            self.stepping = false;
            return Ok(true);
        }
        for (to, incarnation) in due_ticks {
            if self.live_incarnation(to) == Some(incarnation) {
                let input = Input::Tick {
                    input_id: self.input_id(),
                    to,
                };
                self.deliver(input)?;
            }
        }
        self.stepping = false;
        let count = self
            .chosen
            .values()
            .flat_map(|log| log.keys().copied())
            .collect::<BTreeSet<_>>()
            .len();
        if count > self.chosen_count {
            self.chosen_count = count;
            self.last_progress = self.tick;
        } else if self.tick - self.last_progress > self.header.world.deadlock_threshold {
            self.record(
                "bench".into(),
                "deadlock",
                "no_progress",
                json!({"ticks_since_progress":self.tick-self.last_progress}),
            )?;
            return Ok(false);
        }
        Ok(true)
    }
    pub fn run(&mut self, until_tick: u64) -> Result<bool> {
        self.running()?;
        while self.tick < until_tick {
            if !self.step()? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    fn time_turn(&mut self, node: NodeId, why: &'static str) -> Result<()> {
        let id = self.input_id();
        self.dispatch(node, id, why, json!({"to":node, "input_id":id}))
    }

    fn deliver(&mut self, input: Input) -> Result<()> {
        let node = input.to();
        let input_id = input.input_id();
        let (why, mut fields) = tape::input_fields(&input);
        if has_lives(self.header.schema)
            && let Input::Message { envelope, .. } = &input
        {
            fields["from_incarnation"] = json!(self.message_incarnations[&envelope.message_id]);
            fields["to_incarnation"] = json!(self.incarnations[&node]);
        }
        self.dispatch(node, input_id, why, fields)
    }

    fn dispatch(
        &mut self,
        node: NodeId,
        input_id: InputId,
        why: &str,
        mut fields: Value,
    ) -> Result<()> {
        self.stamp_process(node, &mut fields);
        if let Some(clock) = self.clocks.get(&node) {
            fields["observed_at"] = json!(clock.observe(self.tick)?);
        }
        self.record(tape::actor(node), "dispatch", why, fields)?;
        self.turn_open = true;
        let row = self.recorder.rows().last().unwrap();
        if why == "message" {
            self.arrived.remove(&row.get::<MessageId>("message_id")?);
        } else if why == "wake" {
            self.clocks.get_mut(&node).unwrap().registration = None;
        }
        // Context owns only this invocation's private answer. A panic here leaves
        // the committed dispatch and no close; even a caught panic cannot resume.
        let (desires, schedule) = self
            .nodes
            .get_mut(&node)
            .unwrap()
            .as_mut()
            .expect("dispatch requires a live process")
            .answer(row)?;
        let effects = desires
            .into_iter()
            .map(Effect::Protocol)
            .chain(schedule.map(Effect::Schedule))
            .collect();
        let result = self.answer_and_drain(node, input_id, effects);
        if result.is_ok() {
            self.turn_open = false;
        } else {
            self.stopped = true;
        }
        result
    }
    fn cut_after(
        &mut self,
        node: NodeId,
        input: InputId,
        first_desire: u64,
        completed: usize,
        count: usize,
    ) -> Result<bool> {
        let Some(arm) = self.crash_arm.filter(|arm| {
            arm.node == node
                && arm.incarnation == self.incarnations[&node]
                && arm.input_id == input
                && arm.completed_results == completed
        }) else {
            return Ok(false);
        };
        let abandoned = (completed..count)
            .map(|offset| DesireId(first_desire + offset as u64))
            .collect();
        self.end_lifetime(
            node,
            (completed < count).then_some(input),
            abandoned,
            Some(arm),
        )?;
        self.crash_arm = None;
        Ok(true)
    }
    fn answer_and_drain(
        &mut self,
        node: NodeId,
        input: InputId,
        desires: Vec<Effect>,
    ) -> Result<()> {
        let first_desire = self.next_desire;
        let count = desires.len();
        for desire in &desires {
            let id = DesireId(self.next_desire);
            self.next_desire += 1;
            let (why, mut fields) = desire.fields(node, input, id);
            self.stamp_process(node, &mut fields);
            self.record(tape::actor(node), "desire", why, fields)?;
        }
        let mut close = json!({"node":node,"input_id":input,"count":count});
        self.stamp_process(node, &mut close);
        self.record(tape::actor(node), "close", "receive", close)?;
        if self.crash_arm.is_some_and(|arm| {
            arm.node == node
                && arm.incarnation == self.incarnations[&node]
                && arm.input_id == input
                && arm.completed_results > count
        }) {
            return Err("scenario crash cut exceeds the returned answer length".into());
        }
        if self.cut_after(node, input, first_desire, 0, count)? {
            return Ok(());
        }
        for (index, desire) in desires.into_iter().enumerate() {
            let id = DesireId(first_desire + index as u64);
            let (why, mut fields) = desire.fields(node, input, id);
            self.stamp_process(node, &mut fields);
            if matches!(desire, Effect::Protocol(Desire::Send { .. })) {
                fields["message_id"] = json!(MessageId(self.next_message));
                self.next_message += 1;
                if has_lives(self.header.schema) {
                    fields["from_incarnation"] = json!(self.incarnations[&node]);
                }
            }
            self.record("bench".into(), "attempt", why, fields.clone())?;
            if matches!(desire, Effect::Protocol(Desire::Send { .. })) {
                self.message_incarnations.insert(
                    serde_json::from_value(fields["message_id"].clone()).unwrap(),
                    self.incarnations[&node],
                );
            }
            let refusal = if let Effect::Schedule(schedule) = &desire {
                let now = self.clocks[&node].observe(self.tick)?;
                schedule
                    .deadline
                    .filter(|&at| at <= now)
                    .map(|_| "non_future_deadline".to_owned())
            } else if let Effect::Protocol(Desire::Commit { slot, entry }) = &desire {
                if has_lives(self.header.schema) {
                    let (classification, refusal) = classify_claim(
                        &self.chosen,
                        &self.claim_incarnations,
                        node,
                        self.incarnations[&node],
                        *slot,
                        entry,
                    );
                    fields["classification"] = json!(classification);
                    refusal
                } else {
                    agreement_refusal(&self.chosen, node, *slot, entry)
                }
            } else {
                None
            };
            fields["outcome"] = json!(if refusal.is_some() {
                "refused"
            } else {
                "fulfilled"
            });
            fields["reason"] = json!(refusal);
            let mut scheduled = None;
            if let Effect::Protocol(Desire::Send { to, message }) = &desire {
                let delay = self.header.world.base_latency
                    + self.rng.gen_range(0..=self.header.world.jitter);
                let deliver_tick = self
                    .tick
                    .checked_add(delay)
                    .ok_or("delivery time overflow")?;
                fields["delay"] = json!(delay);
                fields["send_tick"] = json!(self.tick);
                fields["deliver_tick"] = json!(deliver_tick);
                scheduled = Some(Envelope {
                    message_id: serde_json::from_value(fields["message_id"].clone()).unwrap(),
                    parent_desire_id: id,
                    from: node,
                    to: *to,
                    payload: message.clone(),
                    send_tick: self.tick,
                    deliver_tick,
                });
            }
            // A committed result is authoritative before its in-memory index.
            self.record("bench".into(), "result", why, fields)?;
            if let Some(reason) = refusal {
                let action = if why == "schedule" {
                    "wake registration"
                } else {
                    "slot claim"
                };
                return Err(format!("{reason}: node {} {action} refused", node.0));
            }
            match desire {
                Effect::Schedule(s) => {
                    self.clocks.get_mut(&node).unwrap().registration = s.deadline
                }
                Effect::Protocol(Desire::Send { .. }) => self.pending.push(scheduled.unwrap()),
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
            }
            if self.cut_after(node, input, first_desire, index + 1, count)? {
                return Ok(());
            }
        }
        Ok(())
    }
    pub fn check_projection(&self) -> Result<Projection> {
        let p = Projection::from_rows(self.rows())?;
        if p.tick != self.tick
            || p.clocks != self.clocks
            || p.persistent != self.persistent
            || p.chosen != self.chosen
            || p.pending != self.pending
            || p.arrived != self.arrived
            || p.incarnations != self.incarnations
            || p.message_incarnations != self.message_incarnations
            || p.claim_incarnations != self.claim_incarnations
            || p.crash_arm != self.crash_arm
            || p.effective_partitions() != self.effective_partitions()
        {
            return Err("tape projections differ from live world state".into());
        }
        let nodes: BTreeMap<_, _> = self
            .nodes
            .iter()
            .map(|(id, node)| (*id, node.is_none()))
            .collect();
        if nodes != p.nodes {
            return Err("tape lifecycle projection differs from live nodes".into());
        }
        Ok(p)
    }
    pub fn finalize(&mut self, reason: &str) -> Result<()> {
        if self.finalized {
            return Err("scenario already finalized".into());
        }
        let p = self.check_projection()?;
        let mut row = Event::new(
            self.tick,
            "bench".into(),
            "finalize",
            "scenario",
            json!({"reason":reason,"account":p.account()}),
        );
        row.seq = self.rows().len() as u64;
        let mut checked = p;
        checked.apply(&row)?;
        self.recorder.append(row)?;
        self.finalized = true;
        Ok(())
    }
}
