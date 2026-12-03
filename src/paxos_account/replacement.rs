//! Replacement premises are reconstructed from the witnessed local Save stream,
//! independently of the inhabitant's grammar, fold, and constructor.
use super::evidence::{Citations, Evidence, proposition};
use super::protocol::{Ballot, Message, Record};
use crate::{Desire, Input, InputId, NodeId, Slot};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const EXHAUSTED: &str = "Multi-Paxos local campaign ballot space exhausted";

#[derive(Default)]
struct Durable {
    reservation: Option<(Ballot, usize)>,
    promise: Option<Ballot>,
    accepted: BTreeMap<Slot, Ballot>,
    saves: Vec<usize>,
    invalid: Vec<usize>,
}

fn judgment(
    name: &str,
    subject: Value,
    line: usize,
    condition: Option<bool>,
    support: Vec<usize>,
    gaps: Vec<String>,
    reason: &str,
) -> Value {
    proposition(
        name,
        "validity",
        subject,
        line,
        match condition {
            Some(true) => "established",
            Some(false) => "violated",
            None => "indeterminate",
        },
        Citations {
            support,
            counterevidence: if condition == Some(false) {
                vec![line]
            } else {
                vec![]
            },
            gaps,
        },
        reason,
    )
}

pub(super) fn evaluate(e: &Evidence) -> (Vec<Value>, Vec<Value>) {
    let mut states = BTreeMap::<NodeId, Durable>::new();
    let mut obligations = Vec::new();
    let mut observations = Vec::new();
    for (offset, row) in e.rows.iter().enumerate() {
        let line = offset + 1;
        if row.what == "recover" {
            let node: NodeId = row.get("node").unwrap();
            let Some(config) = e.config(node) else {
                continue;
            };
            if config.contract.is_none() {
                if row.fields.get("model").and_then(Value::as_str) == Some("reconstructed") {
                    obligations.push(judgment("reconstruction", json!({"node":node,"incarnation":row.fields["incarnation"]}), line, None, vec![1,line], vec![format!("recovery:{}:{line}",node.0)], "The historical bounded contract does not support honest reconstructed recovery; world grammar cannot select a different protocol contract."));
                }
                continue;
            }
            // Protocol declaration alone cannot supply schema-two lifecycle fields.
            if row.fields["model"] != "reconstructed" {
                obligations.push(judgment(
                    "reconstruction",
                    json!({"node":node,"model":row.fields["model"]}),
                    line,
                    None,
                    vec![1, line],
                    e.contract_gaps(node, line),
                    "Retained-state recovery cannot establish a reconstructed successor or empty volatile state under the replacement contract.",
                ));
                continue;
            }
            let state = states.entry(node).or_default();
            let valid = state.invalid.is_empty();
            let exhausted = valid
                && config.active_proposer == Some(node)
                && state
                    .reservation
                    .is_some_and(|(ballot, _)| ballot.0 == u64::MAX);
            let outcome = row.fields["outcome"].as_str();
            let condition = Some({
                if exhausted {
                    outcome == Some("failed") && row.fields["reason"].as_str() == Some(EXHAUSTED)
                } else if valid {
                    outcome == Some("fulfilled")
                } else {
                    outcome == Some("failed")
                }
            });
            let mut support = vec![1, line];
            support.extend(&state.saves);
            obligations.push(judgment("reconstruction", json!({"node":node,"incarnation":row.fields["incarnation"],"previous_incarnation":row.fields["previous_incarnation"],"save_count":state.saves.len(),"expected_outcome":if exhausted || !valid {"failed"} else {"fulfilled"}}), line, condition, support.clone(), vec![], "Recovery consumes the complete projected fulfilled local prefix, with empty volatile state. A malformed prefix or exhausted active local identity fails the whole process rather than installing a partial successor."));
            if exhausted {
                obligations.push(judgment("ballot_exhaustion", json!({"node":node,"incarnation":row.fields["incarnation"],"ballot":state.reservation.map(|(ballot,_)|ballot),"expected_reason":EXHAUSTED}), line, condition, support, vec![], "A fulfilled local maximum reservation is burned even if no Prepare escaped. Reconstruction must fail distinctly without beginning another lifetime; remote maximum promises do not consume local campaign identities."));
            }
            observations.push(json!({"kind":"reconstruction_evidence","node":node,"incarnation":row.fields["incarnation"],"line":line,"outcome":row.fields["outcome"],"reason":row.fields["reason"],"fulfilled_save_lines":state.saves,"save_prefix_sha256":row.fields["save_prefix_sha256"],"volatile_state":"empty","local_reservation":state.reservation.map(|(ballot,_)|ballot),"invalid_save_lines":state.invalid}));
        }
        if row.what == "result" && row.why == "save" {
            let output = &e.outputs[&row.get("desire_id").unwrap()];
            if !e.replacement(output.node) || output.outcome.as_deref() != Some("fulfilled") {
                continue;
            }
            let config = e.config(output.node).unwrap();
            let state = states.entry(output.node).or_default();
            let subject =
                json!({"node":output.node,"incarnation":output.incarnation,"desire_id":output.id});
            let valid;
            match output.record.as_ref().unwrap() {
                Err(_) => valid = false,
                Ok(Record::CampaignReserved { ballot }) => {
                    valid = config.active_proposer == Some(output.node)
                        && config.proposers.contains(&output.node)
                        && ballot.1 == output.node
                        && state
                            .reservation
                            .map_or(ballot.0 == config.initial_round, |(prior, _)| {
                                *ballot > prior
                            });
                    let mut support = vec![1, output.desire_line, line];
                    support.extend(state.reservation.map(|(_, line)| line));
                    obligations.push(judgment("campaign_reservation", json!({"node":output.node,"incarnation":output.incarnation,"ballot":ballot,"desire_id":output.id}), line, Some(valid), support, vec![], "The first fulfilled local reservation uses initial_round and its local owner; every later reservation strictly exceeds the full durable local reservation history, including reservations whose Prepare was abandoned."));
                    if ballot.1 == output.node
                        && state.reservation.is_none_or(|(prior, _)| *ballot > prior)
                    {
                        state.reservation = Some((*ballot, line));
                    }
                }
                Ok(Record::Promised { from_slot, ballot }) => {
                    valid = config.acceptors.contains(&output.node)
                        && *from_slot == config.from_slot
                        && config.proposers.contains(&ballot.1)
                        && state.promise.is_none_or(|prior| *ballot > prior);
                    state.promise = Some(*ballot);
                }
                Ok(Record::Accepted { slot, ballot, .. }) => {
                    valid = config.acceptors.contains(&output.node)
                        && *slot >= config.from_slot
                        && state.promise == Some(*ballot)
                        && state
                            .accepted
                            .get(slot)
                            .is_none_or(|prior| *ballot > *prior);
                    state.accepted.insert(*slot, *ballot);
                }
            }
            if !valid {
                state.invalid.push(line);
            }
            state.saves.push(line);
            obligations.push(judgment("durable_prefix", subject, line, Some(state.invalid.is_empty()), state.saves.clone(), vec![], "Fulfilled records form an ordered local reconstruction grammar: strictly advancing promises, accepted values at the exact promise, and no repeated acceptance Save for one slot/ballot. Unfulfilled desires contribute nothing; a malformed fulfilled record makes reconstruction fail rather than becoming generic uncertainty."));
        }
        if row.what == "attempt" && row.why == "send" {
            let output = &e.outputs[&row.get("desire_id").unwrap()];
            if !e.replacement(output.node) {
                continue;
            }
            if let Some(Ok(Message::Prepare { ballot, .. })) = &output.message {
                let reservation = e.outputs.values().find(|prior| {
                    prior.node == output.node && prior.incarnation == output.incarnation
                        && prior.outcome.as_deref() == Some("fulfilled")
                        && prior.result_line.is_some_and(|saved| saved < line)
                        && matches!(&prior.record,Some(Ok(Record::CampaignReserved { ballot: reserved })) if reserved == ballot)
                });
                let support = reservation.map_or_else(
                    || vec![1, output.desire_line, line],
                    |save| {
                        vec![
                            1,
                            save.desire_line,
                            save.result_line.unwrap(),
                            output.desire_line,
                            line,
                        ]
                    },
                );
                obligations.push(judgment("reservation_before_prepare", json!({"node":output.node,"incarnation":output.incarnation,"ballot":ballot,"desire_id":output.id}), line, Some(reservation.is_some()), support, vec![], "Every admitted Prepare is preceded by a matching fulfilled reservation of this incarnation, not an unfulfilled desire or a predecessor's burned reservation."));
            }
        }
        if row.what == "close" {
            let id: InputId = row.get("input_id").unwrap();
            let answer = &e.projection.answers[&id];
            if !e.replacement(answer.node) {
                continue;
            }
            if matches!(e.projection.inputs[&id], Input::Client { .. }) {
                let starts = answer.desires.iter().any(|(id, _)| {
                    let output = &e.outputs[id];
                    matches!(&output.record, Some(Ok(Record::CampaignReserved { .. })))
                        || matches!(&output.message, Some(Ok(Message::Prepare { .. })))
                });
                obligations.push(judgment("client_activation", json!({"node":answer.node,"incarnation":answer.incarnation,"input_id":id}), line, Some(!starts), vec![e.projection.input_lines[&id],line], vec![], "Client traffic may enqueue values but cannot activate a campaign, including before the incarnation's first Tick and when ticks are disabled."));
            }
            for (id, _) in &answer.desires {
                let output = &e.outputs[id];
                if matches!(&output.record, Some(Ok(Record::CampaignReserved { .. }))) {
                    let first_tick = e
                        .projection
                        .inputs
                        .iter()
                        .filter(|(input_id, input)| {
                            input.to() == answer.node
                                && e.input_incarnation(**input_id) == answer.incarnation
                                && matches!(input, Input::Tick { .. })
                        })
                        .min_by_key(|(id, _)| e.projection.input_lines[id])
                        .map(|(id, _)| *id);
                    let condition = first_tick == Some(answer.input_id) && output.position == 0;
                    obligations.push(judgment("reservation_activation", json!({"node":answer.node,"incarnation":answer.incarnation,"desire_id":output.id,"input_id":answer.input_id}), line, Some(condition), vec![e.projection.input_lines[&answer.input_id],output.desire_line,line], vec![], "A reservation is the first desire of the incarnation's first Tick answer; no client input, later Tick or resumed predecessor drain activates it."));
                }
            }
        }
    }
    (obligations, observations)
}

pub(super) fn coverage(e: &Evidence) -> Vec<Value> {
    e.projection.lifetimes.iter().filter(|(node,_)|e.claimed.contains(node)).flat_map(|(node,lifetimes)| {
        lifetimes.iter().map(move |life| {
            let prefix: Vec<_> = e.outputs.values().filter(|output| output.node == *node
                && output.record.is_some()
                && output.outcome.as_deref() == Some("fulfilled")
                && output.result_line.is_some_and(|line|line < life.start_line)).collect();
            json!({"node":node,"incarnation":life.incarnation,"start_line":life.start_line,"end_line":life.end_line,
                "protocol_contract":e.config(*node).and_then(|config|config.contract),
                "supported":e.config_at(*node,life.start_line).is_some(),
                "volatile_state":"empty","fulfilled_save_lines":prefix.iter().map(|output|output.result_line.unwrap()).collect::<Vec<_>>(),
                "durable_prefix":prefix.iter().map(|output| match &output.desire {Desire::Save { record }=>record,_=>unreachable!()}).collect::<Vec<_>>()})
        })
    }).collect()
}
