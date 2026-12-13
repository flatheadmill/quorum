//! Recorded local time. Only the host sees the translation to synthetic ticks.
use crate::{Context, Incarnation, InputId, NodeId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const SCHEMA: u32 = 3;

/// Comparable only within a single process lifetime.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct LocalTime(pub u64);

#[derive(Clone, Debug, PartialEq)]
pub struct Input {
    pub input_id: InputId,
    pub to: NodeId,
    pub observed_at: LocalTime,
    pub event: Event,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    Start,
    Wake,
    Client(Value),
    Message { from: NodeId, payload: Value },
}

/// A returned Schedule is the last desire in the answer. A missing Schedule
/// preserves the registration; a Schedule with no deadline clears it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Schedule {
    pub deadline: Option<LocalTime>,
}

pub trait Node {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule>;
}

/// Host controls applied to a successful construction only. An armed Start
/// cut counts completed effects, including a terminal Schedule.
#[derive(Clone, Copy, Debug, Default)]
pub struct Start {
    pub offset: u64,
    pub cut: Option<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Clock {
    pub incarnation: Incarnation,
    pub offset: u64,
    pub registration: Option<LocalTime>,
    pub paused: bool,
}

impl Clock {
    pub(crate) fn new(incarnation: Incarnation, offset: u64) -> Self {
        Self {
            incarnation,
            offset,
            registration: None,
            paused: false,
        }
    }

    pub(crate) fn observe(&self, tick: u64) -> crate::Result<LocalTime> {
        tick.checked_add(self.offset)
            .map(LocalTime)
            .ok_or_else(|| "local time overflow".into())
    }

    pub(crate) fn due(&self, tick: u64) -> bool {
        !self.paused
            && self
                .registration
                .is_some_and(|at| at.0.checked_sub(self.offset).is_some_and(|due| due <= tick))
    }
}
