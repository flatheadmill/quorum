//! One local clock, one registration, one turn at a time.
use super::*;
use time::{Input, LocalTime, Schedule};

/// The host chooses what to service next, not an input number or a Wake.
/// An observation belongs to this life only, including an early clock check.
/// Stamp a queued frame at handover, not when it entered the queue.
#[derive(Debug, Clone, PartialEq)]
pub enum Service {
    /// A local request, not a letter. The host supplies a valid prompt
    /// for this inhabitant. Like Time, it has no peer or envelope.
    Prompt {
        observed_at: LocalTime,
        value: Value,
    },
    Received {
        observed_at: LocalTime,
        peer: NodeId,
        frame: Frame,
    },
    Time(LocalTime),
    Stop,
}

/// Start a fresh life at `start`. Call `next` with the currently installed
/// deadline only after draining the entire answer. It may block. A message
/// can replace even an overdue registration before the host services time.
/// A Schedule result records changing a volatile slot, not firing a timer.
/// Stop or any error retires the slot and ends this life.
///
/// As in [run_turns], the host must bind the peer and supply the only outlet.
pub fn run_live(
    path: &Path,
    run: &str,
    spec: &NodeSpec,
    start: LocalTime,
    mut next: impl FnMut(Option<LocalTime>) -> Result<Service>,
    mut out: impl Write,
    mut before_sync: impl FnMut(&EffectId, &Desire) -> io::Result<()>,
) -> Result<()> {
    let mut life = Life::open(path, run, spec)?;
    let mut registration = Schedule { deadline: None };
    let first = Input {
        input_id: rows::next_input(life.high_water)?,
        to: spec.node,
        observed_at: start,
        event: time::Event::Start,
    };
    life.dispatch(
        &first,
        None,
        Some(&mut registration),
        &mut out,
        &mut before_sync,
    )?;

    let mut now = start;
    loop {
        let (input, origin) = match next(registration.deadline)? {
            Service::Stop => return Ok(()),
            Service::Time(at) => {
                if at < now {
                    return Err("clock went backwards within one life".into());
                }
                now = at;
                if registration.deadline.is_none_or(|due| due > at) {
                    continue;
                }
                registration.deadline = None;
                let wake = Input {
                    input_id: rows::next_input(life.high_water)?,
                    to: spec.node,
                    observed_at: at,
                    event: time::Event::Wake,
                };
                (wake, None)
            }
            Service::Prompt { observed_at, value } => {
                let prompt = Input {
                    input_id: rows::next_input(life.high_water)?,
                    to: spec.node,
                    observed_at,
                    event: time::Event::Client(value),
                };
                (prompt, None)
            }
            Service::Received {
                observed_at,
                peer,
                frame,
            } => Turn::Received {
                input_id: rows::next_input(life.high_water)?,
                observed_at,
                peer,
                frame,
            }
            .unpack(run)?,
        };
        rows::validate_input(&input, spec.node, life.high_water, Some(now))?;
        now = input.observed_at;
        life.dispatch(
            &input,
            origin.as_ref(),
            Some(&mut registration),
            &mut out,
            &mut before_sync,
        )?;
    }
}
