use quorum::{
    Context, DesireId, Envelope, Input, InputId, MessageId, Node, NodeId, raft::RaftNode,
};
use serde_json::{Value, json};

fn restore(records: &[Value]) -> RaftNode {
    RaftNode::restore(NodeId(0), 3, 3, records).unwrap()
}

fn answer(node: &mut RaftNode, input: Input) -> Value {
    let mut desires = Vec::new();
    node.receive(&mut Context::new(input.to(), &mut desires), &input);
    serde_json::to_value(desires).unwrap()
}

fn message(node: &mut RaftNode, payload: Value) -> Value {
    let from = payload
        .get("candidate_id")
        .map_or(NodeId(1), |id| serde_json::from_value(id.clone()).unwrap());
    answer(
        node,
        Input::Message {
            input_id: InputId(0),
            envelope: Envelope {
                message_id: MessageId(0),
                parent_desire_id: DesireId(0),
                from,
                to: NodeId(0),
                payload,
                send_tick: 0,
                deliver_tick: 0,
            },
        },
    )
}

fn tick(node: &mut RaftNode) -> Value {
    answer(
        node,
        Input::Tick {
            input_id: InputId(0),
            to: NodeId(0),
        },
    )
}

fn vote(term: u64, candidate: i32, index: i64, log_term: Option<u64>) -> Value {
    json!({
        "type":"request_vote","term":term,"candidate_id":candidate,
        "last_log_index":index,"last_log_term":log_term
    })
}

fn heartbeat(term: u64, index: i64, log_term: Option<u64>, commit: i64) -> Value {
    json!({
        "type":"append_entries","term":term,"leader_id":1,
        "prev_log_index":index,"prev_log_term":log_term,"entries":[],"leader_commit":commit
    })
}

fn saved(answer: &Value) -> Vec<Value> {
    answer
        .as_array()
        .unwrap()
        .iter()
        .filter(|desire| desire["kind"] == "save")
        .map(|desire| desire["record"].clone())
        .collect()
}

fn rejects(records: &[Value], reason: &str) {
    let error = RaftNode::restore(NodeId(0), 3, 3, records)
        .err()
        .expect("impossible durable history must fail construction");
    assert!(error.contains(reason), "{records:?}: {error}");
}

#[test]
fn initial_term_zero_can_cast_a_vote_without_a_term_record() {
    let mut node = restore(&[]);
    assert_eq!(
        message(&mut node, vote(0, 1, -1, None)),
        json!([
            {"kind":"save","record":{"record":"voted_for","term":0,"voted_for":1}},
            {"kind":"send","to":1,"message":{
                "type":"request_vote_response","term":0,"vote_granted":true
            }}
        ])
    );
    let mut replacement = restore(&[json!({"record":"voted_for","term":0,"voted_for":1})]);
    assert_eq!(
        message(&mut replacement, vote(0, 2, -1, None)),
        json!([{"kind":"send","to":2,"message":{
            "type":"request_vote_response","term":0,"vote_granted":false
        }}])
    );
}

#[test]
fn term_without_vote_allows_a_vote_but_term_and_vote_binds_the_candidate() {
    let term = json!({"record":"current_term","term":2});
    let cast = json!({"record":"voted_for","term":2,"voted_for":1});
    let mut term_only = restore(std::slice::from_ref(&term));
    assert_eq!(
        message(&mut term_only, vote(2, 2, -1, None)),
        json!([
            {"kind":"save","record":{"record":"voted_for","term":2,"voted_for":2}},
            {"kind":"send","to":2,"message":{
                "type":"request_vote_response","term":2,"vote_granted":true
            }}
        ])
    );
    let mut voted = restore(&[term, cast.clone(), cast]);
    assert_eq!(
        message(&mut voted, vote(2, 2, -1, None)),
        json!([{"kind":"send","to":2,"message":{
            "type":"request_vote_response","term":2,"vote_granted":false
        }}])
    );
    assert_eq!(
        message(&mut voted, vote(2, 1, -1, None)),
        json!([
            {"kind":"save","record":{"record":"voted_for","term":2,"voted_for":1}},
            {"kind":"send","to":1,"message":{
                "type":"request_vote_response","term":2,"vote_granted":true
            }}
        ])
    );
}

#[test]
fn higher_term_immediately_releases_the_prior_terms_vote_without_clear() {
    let mut node = restore(&[
        json!({"record":"current_term","term":1}),
        json!({"record":"voted_for","term":1,"voted_for":1}),
        json!({"record":"current_term","term":2}),
    ]);
    assert_eq!(
        message(&mut node, vote(2, 2, -1, None)),
        json!([
            {"kind":"save","record":{"record":"voted_for","term":2,"voted_for":2}},
            {"kind":"send","to":2,"message":{
                "type":"request_vote_response","term":2,"vote_granted":true
            }}
        ])
    );
}

#[test]
fn same_term_clear_is_rejected_instead_of_erasing_a_vote() {
    let mut records = vec![
        json!({"record":"current_term","term":2}),
        json!({"record":"voted_for","term":2,"voted_for":1}),
    ];
    let mut voted = restore(&records);
    assert_eq!(
        message(&mut voted, vote(2, 2, -1, None)),
        json!([{"kind":"send","to":2,"message":{
            "type":"request_vote_response","term":2,"vote_granted":false
        }}])
    );
    records.push(json!({"record":"cleared_vote","term":2}));
    rejects(&records, "same-term clear cannot erase a cast vote");
    records.push(json!({"record":"voted_for","term":2,"voted_for":2}));
    rejects(&records, "same-term clear cannot erase a cast vote");
}

#[test]
fn truncate_without_append_leaves_the_shorter_log() {
    let mut node = restore(&[
        json!({"record":"current_term","term":3}),
        json!({"record":"log_append","term":1,"entry":"base"}),
        json!({"record":"log_append","term":2,"entry":"removed"}),
        json!({"record":"log_truncate","len":1}),
    ]);
    assert_eq!(
        message(&mut node, vote(3, 1, 0, Some(1))),
        json!([
            {"kind":"save","record":{"record":"voted_for","term":3,"voted_for":1}},
            {"kind":"send","to":1,"message":{
                "type":"request_vote_response","term":3,"vote_granted":true
            }}
        ])
    );
    assert_eq!(
        message(&mut node, heartbeat(3, 1, Some(2), -1)),
        json!([{"kind":"send","to":1,"message":{
            "type":"append_entries_response","term":3,"success":false,"match_index":-1
        }}])
    );
}

#[test]
fn truncate_then_append_uses_order_and_only_the_surviving_prefix() {
    let mut node = restore(&[
        json!({"record":"current_term","term":3}),
        json!({"record":"log_append","term":2,"entry":"removed"}),
        json!({"record":"log_truncate","len":0}),
        json!({"record":"log_append","term":1,"entry":"replacement"}),
    ]);
    assert_eq!(
        message(&mut node, heartbeat(3, 0, Some(1), 0)),
        json!([
            {"kind":"commit","slot":0,"entry":"replacement"},
            {"kind":"send","to":1,"message":{
                "type":"append_entries_response","term":3,"success":true,"match_index":0
            }}
        ])
    );
}

#[test]
fn saved_log_controls_candidate_eligibility_by_term_then_index() {
    let mut node = restore(&[
        json!({"record":"current_term","term":3}),
        json!({"record":"log_append","term":1,"entry":"a"}),
        json!({"record":"log_append","term":2,"entry":"b"}),
    ]);
    for request in [vote(3, 1, 10, Some(1)), vote(3, 1, 0, Some(2))] {
        assert_eq!(
            message(&mut node, request),
            json!([{"kind":"send","to":1,"message":{
                "type":"request_vote_response","term":3,"vote_granted":false
            }}])
        );
    }
    assert_eq!(
        message(&mut node, vote(3, 1, 1, Some(2))),
        json!([
            {"kind":"save","record":{"record":"voted_for","term":3,"voted_for":1}},
            {"kind":"send","to":1,"message":{
                "type":"request_vote_response","term":3,"vote_granted":true
            }}
        ])
    );
    let mut newer_candidate = restore(&[
        json!({"record":"current_term","term":3}),
        json!({"record":"log_append","term":2,"entry":"a"}),
        json!({"record":"log_append","term":2,"entry":"b"}),
    ]);
    assert_eq!(
        message(&mut newer_candidate, vote(3, 1, 0, Some(3))),
        json!([
            {"kind":"save","record":{"record":"voted_for","term":3,"voted_for":1}},
            {"kind":"send","to":1,"message":{
                "type":"request_vote_response","term":3,"vote_granted":true
            }}
        ])
    );
}

#[test]
fn election_starts_only_at_the_configured_fresh_timeout_with_saved_log_metadata() {
    let mut node = restore(&[
        json!({"record":"current_term","term":4}),
        json!({"record":"voted_for","term":4,"voted_for":1}),
        json!({"record":"log_append","term":3,"entry":"saved"}),
    ]);
    assert_eq!(tick(&mut node), json!([]));
    assert_eq!(tick(&mut node), json!([]));
    assert_eq!(
        tick(&mut node),
        json!([
            {"kind":"save","record":{"record":"current_term","term":5}},
            {"kind":"save","record":{"record":"voted_for","term":5,"voted_for":0}},
            {"kind":"send","to":1,"message":{
                "type":"request_vote","term":5,"candidate_id":0,
                "last_log_index":0,"last_log_term":3
            }},
            {"kind":"send","to":2,"message":{
                "type":"request_vote","term":5,"candidate_id":0,
                "last_log_index":0,"last_log_term":3
            }}
        ])
    );
}

#[test]
fn every_json_entry_including_null_survives_and_can_be_reapplied() {
    for entry in [
        Value::Null,
        json!(false),
        json!(42),
        json!("value"),
        json!([null, {"nested":[true, 7]}]),
        json!({"record":"not_a_record","term":null,"extra":[1, 2]}),
    ] {
        let mut node = restore(&[
            json!({"record":"current_term","term":1}),
            json!({"record":"log_append","term":1,"entry":entry}),
        ]);
        assert_eq!(
            message(&mut node, heartbeat(1, 0, Some(1), 0)),
            json!([
                {"kind":"commit","slot":0,"entry":entry},
                {"kind":"send","to":1,"message":{
                    "type":"append_entries_response","term":1,"success":true,"match_index":0
                }}
            ])
        );
    }
}

#[test]
fn native_save_payloads_restore_votes_without_changing_record_bytes() {
    let mut original = RaftNode::with_election_timeout(NodeId(0), 3, 3);
    let emitted = message(&mut original, vote(2, 1, -1, None));
    assert_eq!(
        emitted,
        json!([
            {"kind":"save","record":{"record":"current_term","term":2}},
            {"kind":"save","record":{"record":"cleared_vote","term":2}},
            {"kind":"save","record":{"record":"voted_for","term":2,"voted_for":1}},
            {"kind":"send","to":1,"message":{
                "type":"request_vote_response","term":2,"vote_granted":true
            }}
        ])
    );
    let mut replacement = restore(&saved(&emitted));
    assert_eq!(
        message(&mut replacement, vote(2, 2, -1, None)),
        json!([{"kind":"send","to":2,"message":{
            "type":"request_vote_response","term":2,"vote_granted":false
        }}])
    );
}

#[test]
fn native_append_and_truncate_saves_restore_log_but_not_volatile_apply_knowledge() {
    let mut original = RaftNode::with_election_timeout(NodeId(0), 3, 3);
    let first = message(
        &mut original,
        json!({
            "type":"append_entries","term":2,"leader_id":1,
            "prev_log_index":-1,"prev_log_term":null,
            "entries":[[1,"base"],[2,null]],"leader_commit":-1
        }),
    );
    assert_eq!(
        first,
        json!([
            {"kind":"save","record":{"record":"current_term","term":2}},
            {"kind":"save","record":{"record":"cleared_vote","term":2}},
            {"kind":"save","record":{"record":"log_append","term":1,"entry":"base"}},
            {"kind":"save","record":{"record":"log_append","term":2,"entry":null}},
            {"kind":"send","to":1,"message":{
                "type":"append_entries_response","term":2,"success":true,"match_index":1
            }}
        ])
    );
    let second = message(
        &mut original,
        json!({
            "type":"append_entries","term":3,"leader_id":1,
            "prev_log_index":0,"prev_log_term":1,
            "entries":[[3,{"new":[null,7]}]],"leader_commit":1
        }),
    );
    assert_eq!(
        second,
        json!([
            {"kind":"save","record":{"record":"current_term","term":3}},
            {"kind":"save","record":{"record":"cleared_vote","term":3}},
            {"kind":"save","record":{"record":"log_truncate","len":1}},
            {"kind":"save","record":{"record":"log_append","term":3,"entry":{"new":[null,7]}}},
            {"kind":"commit","slot":0,"entry":"base"},
            {"kind":"commit","slot":1,"entry":{"new":[null,7]}},
            {"kind":"send","to":1,"message":{
                "type":"append_entries_response","term":3,"success":true,"match_index":1
            }}
        ])
    );
    let mut records = saved(&first);
    records.extend(saved(&second));
    let mut replacement = restore(&records);
    assert_eq!(
        message(&mut replacement, heartbeat(3, 1, Some(3), 1)),
        json!([
            {"kind":"commit","slot":0,"entry":"base"},
            {"kind":"commit","slot":1,"entry":{"new":[null,7]}},
            {"kind":"send","to":1,"message":{
                "type":"append_entries_response","term":3,"success":true,"match_index":1
            }}
        ])
    );
}

#[test]
fn literal_vote_probe_rejects_omission_of_a_fulfilled_vote() {
    let term = json!({"record":"current_term","term":2});
    let mut honest = restore(&[
        term.clone(),
        json!({"record":"voted_for","term":2,"voted_for":1}),
    ]);
    let mut omitted_vote = restore(&[term]);
    assert_eq!(
        message(&mut honest, vote(2, 2, -1, None)),
        json!([{"kind":"send","to":2,"message":{
            "type":"request_vote_response","term":2,"vote_granted":false
        }}])
    );
    assert_eq!(
        message(&mut omitted_vote, vote(2, 2, -1, None)),
        json!([
            {"kind":"save","record":{"record":"voted_for","term":2,"voted_for":2}},
            {"kind":"send","to":2,"message":{
                "type":"request_vote_response","term":2,"vote_granted":true
            }}
        ])
    );
}

#[test]
fn literal_log_probe_rejects_omission_of_a_fulfilled_append() {
    let term = json!({"record":"current_term","term":2});
    let mut honest = restore(&[
        term.clone(),
        json!({"record":"log_append","term":1,"entry":"saved"}),
    ]);
    let mut omitted_append = restore(&[term]);
    assert_eq!(
        message(&mut honest, heartbeat(2, 0, Some(1), 0)),
        json!([
            {"kind":"commit","slot":0,"entry":"saved"},
            {"kind":"send","to":1,"message":{
                "type":"append_entries_response","term":2,"success":true,"match_index":0
            }}
        ])
    );
    assert_eq!(
        message(&mut omitted_append, heartbeat(2, 0, Some(1), 0)),
        json!([{"kind":"send","to":1,"message":{
            "type":"append_entries_response","term":2,"success":false,"match_index":-1
        }}])
    );
}

#[test]
fn every_record_field_is_required_and_extras_are_rejected() {
    let prefix = [
        json!({"record":"current_term","term":2}),
        json!({"record":"log_append","term":1,"entry":null}),
    ];
    for record in [
        json!({"record":"current_term","term":3}),
        json!({"record":"voted_for","term":2,"voted_for":1}),
        json!({"record":"cleared_vote","term":2}),
        json!({"record":"log_append","term":2,"entry":null}),
        json!({"record":"log_truncate","len":0}),
    ] {
        for key in record.as_object().unwrap().keys() {
            let mut missing = record.clone();
            missing.as_object_mut().unwrap().remove(key);
            let mut records = prefix.to_vec();
            records.push(missing);
            rejects(&records, "invalid Raft durable record 2:");
        }
        let mut extra = record;
        extra
            .as_object_mut()
            .unwrap()
            .insert("unexpected".into(), Value::Null);
        let mut records = prefix.to_vec();
        records.push(extra);
        rejects(&records, "invalid Raft durable record 2:");
    }
    for invalid in [
        json!(null),
        json!([]),
        json!("current_term"),
        json!({"record":"unknown"}),
    ] {
        rejects(&[invalid], "invalid Raft durable record 0:");
    }
}

#[test]
fn numeric_fields_do_not_coerce_null_strings_floats_or_out_of_range_values() {
    for raw in ["null", "true", "\"2\"", "-1", "2.0", "18446744073709551616"] {
        let number: Value = serde_json::from_str(raw).unwrap();
        for mut record in [
            json!({"record":"current_term","term":3}),
            json!({"record":"voted_for","term":2,"voted_for":1}),
            json!({"record":"cleared_vote","term":2}),
            json!({"record":"log_append","term":2,"entry":null}),
        ] {
            record["term"] = number.clone();
            rejects(&[record], "invalid Raft durable record 0:");
        }
    }
    for raw in ["null", "false", "\"1\"", "1.0", "2147483648", "-2147483649"] {
        let number: Value = serde_json::from_str(raw).unwrap();
        rejects(
            &[json!({"record":"voted_for","term":0,"voted_for":number})],
            "invalid Raft durable record 0:",
        );
    }
    for raw in ["null", "true", "\"0\"", "-1", "0.0", "18446744073709551616"] {
        let number: Value = serde_json::from_str(raw).unwrap();
        rejects(
            &[json!({"record":"log_truncate","len":number})],
            "invalid Raft durable record 0:",
        );
    }
}

#[test]
fn impossible_ordered_term_vote_and_log_histories_fail_construction() {
    for (records, reason) in [
        (
            json!([{"record":"current_term","term":0}]),
            "current term must strictly increase",
        ),
        (
            json!([{"record":"current_term","term":2},{"record":"current_term","term":2}]),
            "current term must strictly increase",
        ),
        (
            json!([{"record":"current_term","term":2},{"record":"current_term","term":1}]),
            "current term must strictly increase",
        ),
        (
            json!([{"record":"voted_for","term":1,"voted_for":1}]),
            "vote is not in the current term",
        ),
        (
            json!([{"record":"current_term","term":2},{"record":"voted_for","term":1,"voted_for":1}]),
            "vote is not in the current term",
        ),
        (
            json!([{"record":"current_term","term":2},{"record":"voted_for","term":3,"voted_for":1}]),
            "vote is not in the current term",
        ),
        (
            json!([{"record":"voted_for","term":0,"voted_for":-1}]),
            "vote candidate is not a configured member",
        ),
        (
            json!([{"record":"voted_for","term":0,"voted_for":3}]),
            "vote candidate is not a configured member",
        ),
        (
            json!([{"record":"voted_for","term":0,"voted_for":1},{"record":"voted_for","term":0,"voted_for":2}]),
            "conflicting votes in the same term",
        ),
        (
            json!([{"record":"current_term","term":2},{"record":"cleared_vote","term":1}]),
            "clear is not in the current term",
        ),
        (
            json!([{"record":"cleared_vote","term":1}]),
            "clear is not in the current term",
        ),
        (
            json!([{"record":"log_append","term":1,"entry":null}]),
            "log term must be positive and no later than current term",
        ),
        (
            json!([{"record":"current_term","term":1},{"record":"log_append","term":0,"entry":null}]),
            "log term must be positive and no later than current term",
        ),
        (
            json!([{"record":"current_term","term":1},{"record":"log_append","term":2,"entry":null}]),
            "log term must be positive and no later than current term",
        ),
        (
            json!([{"record":"current_term","term":2},{"record":"log_append","term":2,"entry":"a"},{"record":"log_append","term":1,"entry":"b"}]),
            "log terms decrease",
        ),
        (
            json!([{"record":"log_truncate","len":0}]),
            "truncate must strictly shorten the log",
        ),
        (
            json!([{"record":"current_term","term":1},{"record":"log_append","term":1,"entry":null},{"record":"log_truncate","len":1}]),
            "truncate must strictly shorten the log",
        ),
        (
            json!([{"record":"current_term","term":1},{"record":"log_append","term":1,"entry":null},{"record":"log_truncate","len":2}]),
            "truncate must strictly shorten the log",
        ),
        (
            json!([{"record":"log_truncate","len":u64::MAX}]),
            "truncate must strictly shorten the log",
        ),
    ] {
        rejects(records.as_array().unwrap(), reason);
    }
}

#[test]
fn configuration_bounds_fail_closed_and_integer_maxima_remain_exact() {
    for (node, count, timeout) in [
        (0, 0, 3),
        (0, -1, 3),
        (0, i32::MIN, 3),
        (-1, 3, 3),
        (i32::MIN, 3, 3),
        (3, 3, 3),
        (i32::MAX, i32::MAX, 3),
        (0, 3, 0),
    ] {
        assert_eq!(
            RaftNode::restore(NodeId(node), count, timeout, &[])
                .err()
                .unwrap(),
            "invalid Raft node configuration"
        );
    }
    let mut node = RaftNode::restore(
        NodeId(0),
        i32::MAX,
        u64::MAX,
        &[
            json!({"record":"current_term","term":u64::MAX}),
            json!({"record":"log_append","term":u64::MAX,"entry":null}),
        ],
    )
    .unwrap();
    assert_eq!(
        message(&mut node, vote(u64::MAX, i32::MAX - 1, 0, Some(u64::MAX))),
        json!([
            {"kind":"save","record":{
                "record":"voted_for","term":u64::MAX,"voted_for":i32::MAX - 1
            }},
            {"kind":"send","to":i32::MAX - 1,"message":{
                "type":"request_vote_response","term":u64::MAX,"vote_granted":true
            }}
        ])
    );
    assert_eq!(tick(&mut node), json!([]));
}
