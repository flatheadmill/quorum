//! Diagnostic declarations and controls. These use the c24 Raft behavior,
//! never the future protocol contract or its success matrix.
use super::{Case, Work};
use crate::tape::{self, Header, NodeSpec, WorldConfig};
use crate::time::{self, Event, Schedule};
use crate::{Context, Desire, NodeId, Result, Simulator, bridge, raft, scenarios};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::io::Write;

pub const NAMES: [&str; 31] = [
    "judge-idle",
    "judge-no-arm",
    "judge-no-rearm",
    "judge-no-vote",
    "judge-repeat-vote",
    "judge-no-first",
    "judge-omit-send",
    "judge-gap-edge",
    "judge-gap-miss",
    "judge-rival",
    "judge-late-link",
    "judge-held-link",
    "judge-short-holds",
    "judge-outside-held",
    "judge-refused-arm",
    "judge-no-commit",
    "judge-silent-link",
    "judge-outside",
    "judge-no-quorum",
    "judge-pause",
    "judge-long-pause",
    "judge-work",
    "judge-late-knowledge",
    "judge-duplicate",
    "judge-current",
    "judge-drain-late",
    "judge-healed",
    "judge-learned-link",
    "judge-recover-62-timeout-50",
    "judge-recover-61-timeout-50",
    "judge-recover-62-timeout-51",
];

// The diagnostic script consists only of bench decisions. No protocol
// output, earned placement or observed deadline is part of the script.
#[derive(PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Control {
    Spawn(NodeId),
    Crash(NodeId),
    Recover(NodeId),
    Client(NodeId, Value),
    Partition(NodeId, NodeId, u64),
    Pause(NodeId),
    Resume(NodeId),
    Open,
}

impl Control {
    pub(super) fn read(row: &tape::Event) -> Result<Option<Self>> {
        Ok(Some(match row.what.as_str() {
            "spawn" if row.fields["offset"] == 0 => Self::Spawn(row.get("node")?),
            "recover" if row.fields["offset"] == 0 && row.fields["outcome"] == "fulfilled" => {
                Self::Recover(row.get("node")?)
            }
            "crash" if row.fields["cut"].is_null() => Self::Crash(row.get("node")?),
            "external" => Self::Client(row.get("to")?, row.value("message")?),
            "partition" => Self::Partition(row.get("from")?, row.get("to")?, row.get("until")?),
            "pause" => Self::Pause(row.get("node")?),
            "resume" => Self::Resume(row.get("node")?),
            "interval" => Self::Open,
            "arm_crash" | "spawn" | "recover" | "crash" => {
                return Err(format!(
                    "line {}: unexpected bench control",
                    super::line(row)
                ));
            }
            _ => return Ok(None),
        }))
    }
}

pub(super) fn declaration(name: &str) -> Result<Case> {
    if !NAMES.contains(&name) {
        return Err("not a declared progress diagnostic".into());
    }
    let mut c = Case {
        id: name.into(),
        contract: "legacy-raft-diagnostic/1",
        s: 0,
        drain: 0,
        members: vec![NodeId(0), NodeId(1), NodeId(2)],
        live: vec![NodeId(0), NodeId(1), NodeId(2)],
        pause: None,
        link: 3,
        wake_lateness: 1,
        tail: 3,
        acquire_by: 4,
        maintain: false,
        max_gap: 5,
        horizon: 21,
        work: None,
        controls: vec![],
    };
    let x = |by| Work { ordinal: 1, by };
    match name {
        "judge-no-quorum" => c.live.truncate(1),
        "judge-outside" | "judge-outside-held" => c.live.truncate(2),
        "judge-gap-edge" => c.horizon = 16,
        "judge-gap-miss" => c.horizon = 17,
        "judge-pause" | "judge-long-pause" => c.pause = Some((NodeId(2), 0, 1)),
        "judge-work"
        | "judge-no-commit"
        | "judge-late-knowledge"
        | "judge-drain-late"
        | "judge-learned-link"
        | "judge-current"
        | "judge-duplicate"
        | "judge-healed" => {
            c.s = match name {
                "judge-healed" => 10,
                "judge-duplicate" => 9,
                _ => 6,
            };
            c.drain = if matches!(name, "judge-drain-late" | "judge-current") {
                0
            } else {
                1
            };
            c.maintain = true;
            c.acquire_by = c.s;
            c.work = Some(match name {
                "judge-current" => {
                    c.horizon = 6;
                    x(6)
                }
                "judge-late-knowledge" => x(12),
                "judge-duplicate" => Work { ordinal: 2, by: 18 },
                _ => x(13),
            });
        }
        n if n.starts_with("judge-recover-") => {
            c.s = if n == "judge-recover-61-timeout-50" {
                61
            } else {
                62
            };
            c.live = vec![NodeId(0), NodeId(2)];
            c.acquire_by = 220;
            c.horizon = c.s + 600;
            c.work = Some(x(c.horizon));
        }
        _ => (),
    }
    use Control::*;
    let (a, b, d) = (NodeId(0), NodeId(1), NodeId(2));
    let client = |who, v| Client(who, raft::propose(json!(v)));
    let plan = &mut c.controls;
    plan.extend(c.members.iter().map(|&n| (0, Spawn(n))));
    match name {
        "judge-no-quorum" => plan.extend([(0, Crash(b)), (0, Crash(d))]),
        "judge-duplicate" => plan.extend([(5, client(a, "x")), (9, client(a, "x"))]),
        "judge-healed" => plan.extend([(5, Partition(a, d, 9)), (5, client(a, "x"))]),
        n if n.starts_with("judge-recover-") => plan.extend([
            (0, Crash(a)),
            (40, client(b, "x")),
            (50, Crash(b)),
            (c.s, Recover(a)),
        ]),
        "judge-short-holds" => plan.push((0, Partition(a, b, 1))),
        "judge-work"
        | "judge-no-commit"
        | "judge-late-knowledge"
        | "judge-drain-late"
        | "judge-learned-link" => plan.push((6, client(a, "x"))),
        _ => (),
    }
    plan.push((c.s, Open));
    match name {
        "judge-silent-link" | "judge-learned-link" => plan.push((c.s, Partition(b, d, c.s + 30))),
        "judge-pause" | "judge-long-pause" => plan.extend([
            (0, Pause(d)),
            (if name == "judge-pause" { 1 } else { 3 }, Resume(d)),
        ]),
        "judge-late-link" => plan.push((6, Partition(a, d, 12))),
        "judge-held-link" => plan.push((6, Partition(a, d, 30))),
        "judge-outside-held" => plan.extend([(0, Partition(d, a, 30)), (0, Partition(d, b, 30))]),
        "judge-short-holds" => plan.extend([(8, Partition(a, b, 30)), (8, Partition(a, b, 9))]),
        "judge-work" | "judge-no-commit" => plan.push((6, client(a, "y"))),
        "judge-current" => plan.push((6, client(a, "x"))),
        _ => (),
    }
    Ok(c)
}

#[derive(Clone, Copy, Serialize, Deserialize)]
enum Filter {
    None,
    NoArm,
    NoRearm,
    NoVote,
    RepeatVote,
    NoFirst,
    OneTarget,
    Last,
    Rival,
    SecondCommit,
    NoCommit,
    RefusedArm,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Diagnostic {
    wrapped: NodeSpec,
    filter: Filter,
}

pub(crate) fn header(name: &str) -> Result<Header> {
    let c = declaration(name)?;
    let mut old = if let Some(n) = name
        .strip_prefix("judge-")
        .filter(|v| v.starts_with("recover-"))
    {
        bridge::cases::header(n)?
    } else {
        let nodes = c
            .members
            .iter()
            .map(|&node| {
                let timeout = match node.0 {
                    0 => 2,
                    1 if name == "judge-rival" => 6,
                    _ => 100,
                };
                NodeSpec {
                    node,
                    algorithm: "raft".into(),
                    config: json!({"count":3,"election_timeout":timeout}),
                }
            })
            .collect();
        Header::new(
            name,
            7,
            WorldConfig {
                base_latency: 1,
                jitter: 0,
                tick_interval: 1,
                deadlock_threshold: 5000,
            },
            nodes,
            c.members,
        )
    };
    old.schema = 2;
    old.scenario = name.into();
    let mut h = bridge::lift(old)?;
    let filter = match name {
        "judge-no-arm" => Filter::NoArm,
        "judge-no-rearm" => Filter::NoRearm,
        "judge-no-vote" => Filter::NoVote,
        "judge-repeat-vote" => Filter::RepeatVote,
        "judge-no-first" => Filter::NoFirst,
        "judge-omit-send" | "judge-short-holds" => Filter::OneTarget,
        "judge-refused-arm" => Filter::RefusedArm,
        "judge-no-commit" => Filter::NoCommit,
        "judge-gap-edge" | "judge-gap-miss" => Filter::Last,
        "judge-rival" => Filter::Rival,
        "judge-duplicate" => Filter::SecondCommit,
        _ => Filter::None,
    };
    for spec in &mut h.nodes {
        let cfg = Diagnostic {
            wrapped: spec.clone(),
            filter,
        };
        spec.algorithm = "judgment-raft".into();
        spec.config = json!(cfg);
    }
    Ok(h)
}

struct Controlled {
    inner: Box<dyn time::Node>,
    filter: Filter,
}
pub(crate) fn construct(spec: &NodeSpec, records: &[Value]) -> Result<Box<dyn time::Node>> {
    let cfg: Diagnostic = serde_json::from_value(spec.config.clone()).map_err(|e| e.to_string())?;
    if cfg.wrapped.node != spec.node || cfg.wrapped.algorithm != "legacy-tick" {
        return Err("invalid judgment wrapper".into());
    }
    Ok(Box::new(Controlled {
        inner: bridge::construct(&cfg.wrapped, records)?,
        filter: cfg.filter,
    }))
}

impl time::Node for Controlled {
    fn receive(&mut self, ctx: &mut Context, input: &time::Input) -> Option<Schedule> {
        // Change actual outputs before recording, never the resulting tape.
        let schedule = self.inner.receive(ctx, input);
        let now = input.observed_at.0;
        match self.filter {
            Filter::NoArm if matches!(input.event, Event::Start) => return None,
            Filter::NoRearm
                if input.to == NodeId(0) && now == 7 && matches!(input.event, Event::Wake) =>
            {
                return None;
            }
            Filter::RepeatVote if input.to == NodeId(0) => {
                let requests = ctx
                    .desires
                    .iter()
                    .filter(|d| {
                        matches!(d,Desire::Send{message,..}
                    if message["type"]=="request_vote")
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                ctx.desires.extend(requests);
            }
            Filter::RepeatVote
                if matches!(&input.event,Event::Message{payload,..}
                if payload["type"]=="request_vote") =>
            {
                // First request: keep the durable vote, omit the grant.
                // Repeated request: grant without writing that vote again.
                let first = ctx.desires.iter().any(|d| {
                    matches!(d,Desire::Save{record}
                    if record["record"]=="current_term")
                });
                ctx.desires.retain(|d| {
                    if first {
                        !matches!(d, Desire::Send { .. })
                    } else {
                        !matches!(d,Desire::Save{record} if record["record"]=="voted_for")
                    }
                });
            }
            Filter::NoVote if input.to != NodeId(0) => ctx
                .desires
                .retain(|d| !matches!(d,Desire::Save{record} if record["record"]=="voted_for")),
            Filter::RefusedArm
                if input.to == NodeId(0) && now == 12 && matches!(input.event, Event::Wake) =>
            {
                return Some(Schedule {
                    deadline: Some(input.observed_at),
                });
            }
            Filter::NoCommit if now > 6 => {
                ctx.desires.retain(|d| !matches!(d, Desire::Commit { .. }))
            }
            Filter::SecondCommit if input.to == NodeId(2) => ctx
                .desires
                .retain(|d| !matches!(d,Desire::Commit{slot,..} if slot.0==1)),
            _ if input.to == NodeId(0) => {
                let omit = match self.filter {
                    Filter::NoFirst if now == 4 => Some(NodeId(2)),
                    Filter::OneTarget if now >= 7 => Some(NodeId(2)),
                    Filter::Last if now >= 17 => Some(NodeId(2)),
                    Filter::Rival if now >= 7 => Some(NodeId(1)),
                    _ => None,
                };
                ctx.desires.retain(|d|!matches!(d,Desire::Send{to,message} if Some(*to)==omit && message["type"]=="append_entries"));
            }
            _ => (),
        }
        schedule
    }
}

pub(crate) fn capture(name: &str, output: Box<dyn Write>) -> Result<Simulator> {
    let c = declaration(name)?;
    let mut w = Simulator::timed(header(name)?, output, scenarios::timed_factory)?;
    use Control::*;
    for (at, control) in &c.controls {
        w.run(*at)?;
        match control {
            Spawn(n) => w.spawn(*n)?,
            Crash(n) => w.crash(*n)?,
            Recover(n) => w.recover(*n)?,
            Client(n, v) => w.client_message(*n, v)?,
            Partition(a, b, until) => w.partition(*a, *b, until - at)?,
            Pause(n) => w.pause(*n)?,
            Resume(n) => w.resume(*n)?,
            Open => w.open_interval(&c.digest())?,
        }
    }
    match w.run(c.horizon + c.tail) {
        Err(_)
            if name == "judge-refused-arm"
                && w.check_projection()?.stopped.as_deref() == Some("non_future_deadline") =>
        {
            w.finalize("refused")?
        }
        Err(e) => return Err(e),
        Ok(_) => w.finalize("horizon")?,
    }
    Ok(w)
}
