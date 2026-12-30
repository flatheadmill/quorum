//! The endpoint's subset of the tape. No sender clocks, pending queues,
//! or assertions about the peer behind a scripted input. "when" is the
//! local observation for the turn, not a timestamp for a system call.
use super::*;
use crate::DesireId;
use serde_json::json;

pub(super) fn header(run: &str, spec: &NodeSpec) -> Event {
    Event::new(
        0,
        tape::actor(spec.node),
        "header",
        "endpoint",
        json!({"schema":"endpoint/2","run":run,"spec":spec,"clock":"observed_at",
               "implementation":tape::Implementation::current()}),
    )
}

pub(super) fn successor(last: Option<Incarnation>) -> Result<Incarnation> {
    match last {
        None => Ok(Incarnation(0)),
        Some(life) => life
            .0
            .checked_add(1)
            .map(Incarnation)
            .ok_or("no more lives".into()),
    }
}

pub(super) fn next_input(high: Option<InputId>) -> Result<InputId> {
    match high {
        None => Ok(InputId(0)),
        Some(id) => {
            id.0.checked_add(1)
                .map(InputId)
                .ok_or("no more inputs".into())
        }
    }
}

pub(super) fn validate_input(
    input: &time::Input,
    node: NodeId,
    high: Option<InputId>,
    previous: Option<time::LocalTime>,
) -> Result<()> {
    if input.to != node {
        return Err("input for another endpoint".into());
    }
    if high.is_some_and(|id| input.input_id <= id) {
        return Err("input id not above high water".into());
    }
    if matches!(input.event, time::Event::Start) != previous.is_none() {
        return Err("each life requires exactly one initial Start".into());
    }
    if previous.is_some_and(|at| input.observed_at < at) {
        return Err("clock went backwards within one life".into());
    }
    Ok(())
}

pub(super) fn dispatch(
    input: &time::Input,
    life: Incarnation,
    origin: Option<&EffectId>,
    live: bool,
) -> Event {
    let mut fields = json!({"input_id":input.input_id,"to":input.to,
                            "observed_at":input.observed_at,"incarnation":life});
    let why = match &input.event {
        time::Event::Start => {
            if live {
                fields["live"] = json!(true);
            }
            "start"
        }
        time::Event::Wake => "wake",
        time::Event::Client(value) => {
            fields["message"] = value.clone();
            "client"
        }
        time::Event::Message { from, payload } => {
            fields["from"] = json!(from);
            fields["message"] = payload.clone();
            if let Some(id) = origin {
                fields["source"] = json!("frame");
                fields["origin"] = json!(id);
            } else {
                fields["source"] = json!("scripted");
            }
            "message"
        }
    };
    Event::new(
        input.observed_at.0,
        tape::actor(input.to),
        "dispatch",
        why,
        fields,
    )
}

pub(super) fn want(
    input: &time::Input,
    life: Incarnation,
    index: usize,
    seq: u64,
    effect: &Effect,
) -> Event {
    // In a local account the desire's sequence is a convenient unique id.
    let (why, mut fields) = effect.fields(input.to, input.input_id, DesireId(seq));
    fields["incarnation"] = json!(life);
    fields["index"] = json!(index);
    Event::new(
        input.observed_at.0,
        tape::actor(input.to),
        "desire",
        why,
        fields,
    )
}

pub(super) fn close(input: &time::Input, life: Incarnation, count: usize) -> Event {
    Event::new(
        input.observed_at.0,
        tape::actor(input.to),
        "close",
        "receive",
        json!({"node":input.to,"incarnation":life,"input_id":input.input_id,"count":count}),
    )
}

pub(super) fn attempt(want: &Event) -> Event {
    let mut row = want.clone();
    row.what = "attempt".into();
    row
}

pub(super) fn result(want: &Event) -> Event {
    let mut row = want.clone();
    row.what = "result".into();
    row.fields.insert("outcome".into(), json!("fulfilled"));
    row.fields.insert("reason".into(), Value::Null);
    row
}
