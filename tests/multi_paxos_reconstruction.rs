use quorum::multi_paxos::{Config, Contract, InitialState, MultiPaxosNode, propose};
use quorum::projection::{Projection, Tape};
use quorum::replay::{self, Mode};
use quorum::tape::{self, Header, NodeSpec, WorldConfig};
use quorum::{
    Context, Desire, DesireId, Envelope, Incarnation, Input, InputId, MessageId, Node, NodeId,
    Simulator, Slot,
};
use serde_json::{Value, json};
use std::io;

fn config(active: bool) -> Config {
    Config {
        contract: Contract::Replacement,
        acceptors: vec![NodeId(3), NodeId(1), NodeId(2)],
        learners: vec![NodeId(0)],
        proposers: vec![NodeId(0), NodeId(1), NodeId(2)],
        active_proposer: active.then_some(NodeId(0)),
        from_slot: Slot(0),
        initial_round: 2,
        initial_state: InitialState::Empty,
    }
}

fn restore(node: i32, config: Config, records: &[Value]) -> MultiPaxosNode {
    MultiPaxosNode::restore(NodeId(node), config, records).unwrap()
}

fn answer(node: &mut MultiPaxosNode, input: Input) -> Value {
    let mut desires = Vec::new();
    node.receive(&mut Context::new(input.to(), &mut desires), &input);
    serde_json::to_value(desires).unwrap()
}

fn message(node: &mut MultiPaxosNode, to: i32, from: i32, payload: Value) -> Value {
    answer(
        node,
        Input::Message {
            input_id: InputId(0),
            envelope: Envelope {
                message_id: MessageId(0),
                parent_desire_id: DesireId(0),
                from: NodeId(from),
                to: NodeId(to),
                payload,
                send_tick: 0,
                deliver_tick: 0,
            },
        },
    )
}

fn tick(node: &mut MultiPaxosNode) -> Value {
    answer(
        node,
        Input::Tick {
            input_id: InputId(0),
            to: NodeId(0),
        },
    )
}

fn client(node: &mut MultiPaxosNode, value: Value) -> Value {
    answer(
        node,
        Input::Client {
            input_id: InputId(0),
            to: NodeId(0),
            payload: propose(value),
        },
    )
}

fn rejects(node: i32, config: Config, records: &[Value], reason: &str) {
    let error = MultiPaxosNode::restore(NodeId(node), config, records)
        .err()
        .expect("impossible local durability must fail reconstruction");
    assert!(error.contains(reason), "{records:?}: {error}");
}

#[test]
fn fulfilled_promise_without_reply_constrains_the_first_later_input() {
    let mut node = restore(
        1,
        config(false),
        &[json!({"record":"promised","from_slot":0,"ballot":[4,2]})],
    );
    assert_eq!(
        message(
            &mut node,
            1,
            0,
            json!({
                "type":"prepare","from_slot":0,"ballot":[4,0]
            })
        ),
        json!([{"kind":"send","to":0,"message":{
            "type":"nack","rejected_ballot":[4,0],"promised_ballot":[4,2]
        }}])
    );
    assert_eq!(
        message(
            &mut node,
            1,
            2,
            json!({
                "type":"prepare","from_slot":0,"ballot":[4,2]
            })
        ),
        json!([{"kind":"send","to":2,"message":{
            "type":"promise","from_slot":0,"ballot":[4,2],"accepted":[]
        }}])
    );
}

#[test]
fn accepted_without_reply_restores_sparse_values_and_exact_repeat_support() {
    let records = [
        json!({"record":"promised","from_slot":0,"ballot":[2,0]}),
        json!({"record":"accepted","slot":7,"ballot":[2,0],"value":"old"}),
        json!({"record":"accepted","slot":2,"ballot":[2,0],"value":null}),
        json!({"record":"promised","from_slot":0,"ballot":[3,2]}),
        json!({"record":"accepted","slot":7,"ballot":[3,2],"value":{"new":[1,null]}}),
    ];
    let mut node = restore(1, config(false), &records);
    assert_eq!(
        message(
            &mut node,
            1,
            2,
            json!({
                "type":"prepare","from_slot":0,"ballot":[3,2]
            })
        ),
        json!([{"kind":"send","to":2,"message":{
            "type":"promise","from_slot":0,"ballot":[3,2],"accepted":[
                {"slot":2,"ballot":[2,0],"value":null},
                {"slot":7,"ballot":[3,2],"value":{"new":[1,null]}}
            ]
        }}])
    );
    assert_eq!(
        message(
            &mut node,
            1,
            2,
            json!({
                "type":"accept","slot":7,"ballot":[3,2],"value":{"new":[1,null]}
            })
        ),
        json!([{"kind":"send","to":2,"message":{
            "type":"accepted","slot":7,"ballot":[3,2],"value":{"new":[1,null]}
        }}])
    );
    assert_eq!(
        message(
            &mut node,
            1,
            0,
            json!({
                "type":"accept","slot":7,"ballot":[2,0],"value":"conflicting-but-stale"
            })
        ),
        json!([{"kind":"send","to":0,"message":{
            "type":"nack","rejected_ballot":[2,0],"promised_ballot":[3,2]
        }}])
    );
}

#[test]
fn native_answer_cuts_distinguish_unsaved_promise_and_unsaved_acceptance() {
    let mut original = restore(1, config(false), &[]);
    let response = message(
        &mut original,
        1,
        0,
        json!({
            "type":"accept","slot":0,"ballot":[2,0],"value":"x"
        }),
    );
    assert_eq!(
        response,
        json!([
            {"kind":"save","record":{"record":"promised","from_slot":0,"ballot":[2,0]}},
            {"kind":"save","record":{"record":"accepted","slot":0,"ballot":[2,0],"value":"x"}},
            {"kind":"send","to":0,"message":{"type":"accepted","slot":0,"ballot":[2,0],"value":"x"}}
        ])
    );
    let saves: Vec<Value> = response.as_array().unwrap()[..2]
        .iter()
        .map(|desire| desire["record"].clone())
        .collect();
    let expected = [
        json!([
            {"kind":"save","record":{"record":"promised","from_slot":0,"ballot":[2,0]}},
            {"kind":"send","to":0,"message":{"type":"promise","from_slot":0,"ballot":[2,0],"accepted":[]}}
        ]),
        json!([{"kind":"send","to":0,"message":{
            "type":"promise","from_slot":0,"ballot":[2,0],"accepted":[]
        }}]),
        json!([{"kind":"send","to":0,"message":{
            "type":"promise","from_slot":0,"ballot":[2,0],"accepted":[{"slot":0,"ballot":[2,0],"value":"x"}]
        }}]),
    ];
    for (cut, expected) in expected.into_iter().enumerate() {
        let mut replacement = restore(1, config(false), &saves[..cut]);
        assert_eq!(
            message(
                &mut replacement,
                1,
                0,
                json!({
                    "type":"prepare","from_slot":0,"ballot":[2,0]
                })
            ),
            expected
        );
    }
}

#[test]
fn first_tick_reserves_before_prepares_and_later_ticks_never_retry() {
    let mut node = restore(0, config(true), &[]);
    assert_eq!(client(&mut node, json!("queued")), json!([]));
    assert_eq!(
        message(
            &mut node,
            0,
            1,
            json!({
                "type":"promise","ballot":[2,0],"from_slot":0,"accepted":[]
            })
        ),
        json!([])
    );
    assert_eq!(
        tick(&mut node),
        json!([
            {"kind":"save","record":{"record":"campaign_reserved","ballot":[2,0]}},
            {"kind":"send","to":1,"message":{"type":"prepare","ballot":[2,0],"from_slot":0}},
            {"kind":"send","to":2,"message":{"type":"prepare","ballot":[2,0],"from_slot":0}},
            {"kind":"send","to":3,"message":{"type":"prepare","ballot":[2,0],"from_slot":0}}
        ])
    );
    assert_eq!(
        message(
            &mut node,
            0,
            1,
            json!({
                "type":"nack","rejected_ballot":[2,0],"promised_ballot":[9,1]
            })
        ),
        json!([])
    );
    assert_eq!(tick(&mut node), json!([]));
    assert_eq!(tick(&mut node), json!([]));
    assert_eq!(
        message(
            &mut node,
            0,
            1,
            json!({
                "type":"promise","ballot":[2,0],"from_slot":0,"accepted":[]
            })
        ),
        json!([])
    );
    assert_eq!(
        message(
            &mut node,
            0,
            2,
            json!({
                "type":"promise","ballot":[2,0],"from_slot":0,"accepted":[]
            })
        ),
        json!([
            {"kind":"send","to":1,"message":{"type":"accept","ballot":[2,0],"slot":0,"value":"queued"}},
            {"kind":"send","to":2,"message":{"type":"accept","ballot":[2,0],"slot":0,"value":"queued"}},
            {"kind":"send","to":3,"message":{"type":"accept","ballot":[2,0],"slot":0,"value":"queued"}}
        ])
    );
}

#[test]
fn replacement_forgets_clients_adoption_proposals_replies_allocation_and_learning() {
    let mut original = restore(0, config(true), &[]);
    client(&mut original, json!("old-a"));
    client(&mut original, json!("old-b"));
    tick(&mut original);
    message(
        &mut original,
        0,
        1,
        json!({
            "type":"promise","ballot":[2,0],"from_slot":0,"accepted":[
                {"slot":0,"ballot":[1,1],"value":"old-adoption"},
                {"slot":9,"ballot":[1,1],"value":"unused-adoption"}
            ]
        }),
    );
    let proposals = message(
        &mut original,
        0,
        2,
        json!({
            "type":"promise","ballot":[2,0],"from_slot":0,"accepted":[]
        }),
    );
    assert_eq!(
        proposals
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["message"]["slot"].clone())
            .collect::<Vec<_>>(),
        vec![
            json!(0),
            json!(0),
            json!(0),
            json!(1),
            json!(1),
            json!(1),
            json!(2),
            json!(2),
            json!(2)
        ]
    );
    assert_eq!(
        message(
            &mut original,
            0,
            1,
            json!({
                "type":"accepted","ballot":[2,0],"slot":1,"value":"old-a"
            })
        ),
        json!([])
    );
    assert_eq!(
        message(
            &mut original,
            0,
            2,
            json!({
                "type":"chosen","ballot":[8,2],"slot":8,"value":"learned"
            })
        ),
        json!([{"kind":"commit","slot":8,"entry":"learned"}])
    );

    let mut replacement = restore(
        0,
        config(true),
        &[json!({"record":"campaign_reserved","ballot":[2,0]})],
    );
    assert_eq!(
        message(
            &mut replacement,
            0,
            2,
            json!({
                "type":"accepted","ballot":[2,0],"slot":1,"value":"old-a"
            })
        ),
        json!([])
    );
    assert_eq!(
        message(
            &mut replacement,
            0,
            2,
            json!({
                "type":"chosen","ballot":[8,2],"slot":8,"value":"learned"
            })
        ),
        json!([{"kind":"commit","slot":8,"entry":"learned"}])
    );
    assert_eq!(
        message(
            &mut replacement,
            0,
            2,
            json!({
                "type":"chosen","ballot":[8,2],"slot":8,"value":"learned"
            })
        ),
        json!([])
    );
    assert_eq!(client(&mut replacement, json!("fresh")), json!([]));
    assert_eq!(
        tick(&mut replacement),
        json!([
            {"kind":"save","record":{"record":"campaign_reserved","ballot":[3,0]}},
            {"kind":"send","to":1,"message":{"type":"prepare","ballot":[3,0],"from_slot":0}},
            {"kind":"send","to":2,"message":{"type":"prepare","ballot":[3,0],"from_slot":0}},
            {"kind":"send","to":3,"message":{"type":"prepare","ballot":[3,0],"from_slot":0}}
        ])
    );
    assert_eq!(
        message(
            &mut replacement,
            0,
            1,
            json!({
                "type":"promise","ballot":[2,0],"from_slot":0,"accepted":[]
            })
        ),
        json!([])
    );
    assert_eq!(
        message(
            &mut replacement,
            0,
            2,
            json!({
                "type":"promise","ballot":[3,0],"from_slot":0,"accepted":[]
            })
        ),
        json!([])
    );
    assert_eq!(
        message(
            &mut replacement,
            0,
            1,
            json!({
                "type":"promise","ballot":[3,0],"from_slot":0,"accepted":[]
            })
        ),
        json!([
            {"kind":"send","to":1,"message":{"type":"accept","ballot":[3,0],"slot":0,"value":"fresh"}},
            {"kind":"send","to":2,"message":{"type":"accept","ballot":[3,0],"slot":0,"value":"fresh"}},
            {"kind":"send","to":3,"message":{"type":"accept","ballot":[3,0],"slot":0,"value":"fresh"}}
        ])
    );
    assert_eq!(
        message(
            &mut replacement,
            0,
            1,
            json!({
                "type":"accepted","ballot":[2,0],"slot":0,"value":"fresh"
            })
        ),
        json!([])
    );
    assert_eq!(
        message(
            &mut replacement,
            0,
            2,
            json!({
                "type":"accepted","ballot":[3,0],"slot":0,"value":"fresh"
            })
        ),
        json!([])
    );
    assert_eq!(
        message(
            &mut replacement,
            0,
            1,
            json!({
                "type":"accepted","ballot":[3,0],"slot":0,"value":"fresh"
            })
        ),
        json!([
            {"kind":"commit","slot":0,"entry":"fresh"},
            {"kind":"send","to":0,"message":{"type":"chosen","ballot":[3,0],"slot":0,"value":"fresh"}}
        ])
    );
}

#[test]
fn recovery_rejects_unknown_missing_extra_and_unrepresentable_record_fields() {
    for record in [
        json!(null),
        json!([]),
        json!({"record":"unknown"}),
        json!({"record":"campaign_reserved"}),
        json!({"record":"campaign_reserved","ballot":[2,0],"extra":0}),
        json!({"record":"campaign_reserved","ballot":[2,0,0]}),
        json!({"record":"campaign_reserved","ballot":[-1,0]}),
        json!({"record":"campaign_reserved","ballot":[2,2147483648_u64]}),
        json!({"record":"promised","ballot":[2,0]}),
        json!({"record":"promised","from_slot":null,"ballot":[2,0]}),
        json!({"record":"promised","from_slot":0,"ballot":[2,0],"value":null}),
        json!({"record":"accepted","slot":0,"ballot":[2,0]}),
        json!({"record":"accepted","slot":-1,"ballot":[2,0],"value":null}),
        json!({"record":"accepted","slot":0,"ballot":[2,0],"value":null,"extra":0}),
        serde_json::from_str(r#"{"record":"campaign_reserved","ballot":[18446744073709551616,0]}"#)
            .unwrap(),
    ] {
        rejects(0, config(true), &[record], "invalid record");
    }
}

#[test]
fn recovery_rejects_wrong_ownership_suffix_roles_and_nonmonotone_histories() {
    for owner in [-1, 4] {
        rejects(
            1,
            config(false),
            &[json!({"record":"promised","from_slot":0,"ballot":[2,owner]})],
            "owner is not a configured proposer",
        );
        rejects(
            1,
            config(false),
            &[json!({"record":"accepted","slot":0,"ballot":[2,owner],"value":"x"})],
            "owner is not a configured proposer",
        );
    }
    rejects(
        0,
        config(true),
        &[json!({"record":"promised","from_slot":0,"ballot":[2,1]})],
        "non-acceptor",
    );
    rejects(
        0,
        config(true),
        &[json!({"record":"accepted","slot":0,"ballot":[2,1],"value":"x"})],
        "non-acceptor",
    );
    rejects(
        1,
        config(false),
        &[json!({"record":"promised","from_slot":1,"ballot":[2,0]})],
        "from_slot",
    );
    let mut suffix = config(false);
    suffix.from_slot = Slot(5);
    rejects(
        1,
        suffix,
        &[
            json!({"record":"promised","from_slot":5,"ballot":[2,0]}),
            json!({"record":"accepted","slot":4,"ballot":[2,0],"value":"x"}),
        ],
        "precedes configured suffix",
    );
    for second in [[2, 0], [1, 2], [2, 0]] {
        rejects(
            1,
            config(false),
            &[
                json!({"record":"promised","from_slot":0,"ballot":[2,0]}),
                json!({"record":"promised","from_slot":0,"ballot":second}),
            ],
            "strictly increase",
        );
    }
    rejects(
        1,
        config(false),
        &[json!({"record":"accepted","slot":0,"ballot":[2,0],"value":"x"})],
        "exact current promise",
    );
    for ballot in [[1, 0], [2, 1], [3, 0]] {
        rejects(
            1,
            config(false),
            &[
                json!({"record":"promised","from_slot":0,"ballot":[2,0]}),
                json!({"record":"accepted","slot":0,"ballot":ballot,"value":"x"}),
            ],
            "exact current promise",
        );
    }
    for (value, reason) in [
        (json!("x"), "repeated acceptance"),
        (json!("y"), "conflicting acceptance"),
    ] {
        rejects(
            1,
            config(false),
            &[
                json!({"record":"promised","from_slot":0,"ballot":[2,0]}),
                json!({"record":"accepted","slot":0,"ballot":[2,0],"value":"x"}),
                json!({"record":"accepted","slot":0,"ballot":[2,0],"value":value}),
            ],
            reason,
        );
    }
    for (node, active, ballot) in [(0, false, [2, 0]), (1, true, [2, 1]), (0, true, [2, 1])] {
        rejects(
            node,
            config(active),
            &[json!({"record":"campaign_reserved","ballot":ballot})],
            "active local proposer",
        );
    }
    rejects(
        0,
        config(true),
        &[json!({"record":"campaign_reserved","ballot":[3,0]})],
        "begin at initial_round",
    );
    for round in [0, 1, 2] {
        rejects(
            0,
            config(true),
            &[
                json!({"record":"campaign_reserved","ballot":[2,0]}),
                json!({"record":"campaign_reserved","ballot":[round,0]}),
            ],
            "strictly increase",
        );
    }
}

#[test]
fn reservation_sequence_uses_local_maximum_not_remote_acceptor_watermark() {
    let mut cfg = config(true);
    cfg.acceptors.push(NodeId(0));
    let mut node = restore(
        0,
        cfg,
        &[
            json!({"record":"campaign_reserved","ballot":[2,0]}),
            json!({"record":"promised","from_slot":0,"ballot":[u64::MAX,2]}),
            json!({"record":"accepted","slot":u64::MAX,"ballot":[u64::MAX,2],"value":null}),
            json!({"record":"campaign_reserved","ballot":[7,0]}),
        ],
    );
    assert_eq!(
        tick(&mut node),
        json!([
            {"kind":"save","record":{"record":"campaign_reserved","ballot":[8,0]}},
            {"kind":"send","to":0,"message":{"type":"prepare","ballot":[8,0],"from_slot":0}},
            {"kind":"send","to":1,"message":{"type":"prepare","ballot":[8,0],"from_slot":0}},
            {"kind":"send","to":2,"message":{"type":"prepare","ballot":[8,0],"from_slot":0}},
            {"kind":"send","to":3,"message":{"type":"prepare","ballot":[8,0],"from_slot":0}}
        ])
    );
    assert_eq!(
        message(
            &mut node,
            0,
            0,
            json!({
                "type":"prepare","ballot":[8,0],"from_slot":0
            })
        ),
        json!([{"kind":"send","to":0,"message":{
            "type":"nack","rejected_ballot":[8,0],"promised_ballot":[u64::MAX,2]
        }}])
    );
    assert_eq!(
        message(
            &mut node,
            0,
            2,
            json!({
                "type":"prepare","ballot":[u64::MAX,2],"from_slot":0
            })
        ),
        json!([{"kind":"send","to":2,"message":{
            "type":"promise","ballot":[u64::MAX,2],"from_slot":0,"accepted":[
                {"slot":u64::MAX,"ballot":[u64::MAX,2],"value":null}
            ]
        }}])
    );
}

fn factory(spec: &NodeSpec, records: &[Value]) -> quorum::Result<Box<dyn Node>> {
    Ok(Box::new(MultiPaxosNode::restore(
        spec.node,
        serde_json::from_value(spec.config.clone()).map_err(|error| error.to_string())?,
        records,
    )?))
}

fn world(initial_round: u64, ticks: bool) -> Simulator {
    let mut header = Header::new(
        "native-paxos-reconstruction",
        19,
        WorldConfig {
            base_latency: 1,
            jitter: 0,
            tick_interval: u64::from(ticks),
            deadlock_threshold: 100,
        },
        (0..4)
            .map(|id| {
                let mut config = config(true);
                config.initial_round = initial_round;
                NodeSpec {
                    node: NodeId(id),
                    algorithm: "multi-paxos".into(),
                    config: serde_json::to_value(config).unwrap(),
                }
            })
            .collect(),
        vec![NodeId(1), NodeId(2), NodeId(3)],
    );
    header.schema = 2;
    let mut sim = Simulator::new(header, Box::new(io::sink()), factory).unwrap();
    sim.spawn_all().unwrap();
    sim
}

fn finish(mut sim: Simulator) -> Tape {
    sim.finalize("horizon").unwrap();
    let source = Tape::read(&tape::encode(sim.rows())).unwrap();
    for end in 0..=source.rows.len() {
        Projection::from_rows(&source.rows[..end]).unwrap();
    }
    replay::replay(&source, Mode::Strict, factory).unwrap();
    source
}

#[test]
fn client_only_traffic_with_ticks_disabled_cannot_activate_even_after_recovery() {
    let mut sim = world(2, false);
    sim.client_message(NodeId(0), propose(json!("predecessor")))
        .unwrap();
    sim.run(3).unwrap();
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    sim.client_message(NodeId(0), propose(json!("successor")))
        .unwrap();
    sim.run(6).unwrap();
    assert!(sim.pending().is_empty());
    assert!(sim.persistent().values().all(Vec::is_empty));
    let source = finish(sim);
    assert!(
        source
            .projection
            .answers
            .values()
            .all(|answer| answer.desires.is_empty())
    );
}

#[test]
fn before_and_after_reservation_cuts_burn_only_fulfilled_saves() {
    for (cut, round) in [(0, 2), (1, 3)] {
        let mut sim = world(2, true);
        sim.client_message(NodeId(0), propose(json!("forgotten")))
            .unwrap();
        let first_tick = sim.next_input_id();
        sim.arm_crash(NodeId(0), first_tick, cut).unwrap();
        sim.step().unwrap();
        assert_eq!(sim.live_incarnation(NodeId(0)), None);
        assert!(sim.pending().is_empty());
        assert_eq!(
            sim.persistent()[&NodeId(0)],
            if cut == 0 {
                vec![]
            } else {
                vec![json!({"record":"campaign_reserved","ballot":[2,0]})]
            }
        );
        sim.recover(NodeId(0)).unwrap();
        let first_successor_tick = sim.next_input_id();
        sim.step().unwrap();
        assert_eq!(sim.live_incarnation(NodeId(0)), Some(Incarnation(1)));
        let source = finish(sim);
        let desires: Vec<Desire> = source.projection.answers[&first_successor_tick]
            .desires
            .iter()
            .map(|(_, desire)| desire.clone())
            .collect();
        assert_eq!(
            serde_json::to_value(desires).unwrap(),
            json!([
                {"kind":"save","record":{"record":"campaign_reserved","ballot":[round,0]}},
                {"kind":"send","to":1,"message":{"type":"prepare","ballot":[round,0],"from_slot":0}},
                {"kind":"send","to":2,"message":{"type":"prepare","ballot":[round,0],"from_slot":0}},
                {"kind":"send","to":3,"message":{"type":"prepare","ballot":[round,0],"from_slot":0}}
            ])
        );
    }
}

#[test]
fn maximum_initial_round_is_usable_unfulfilled_max_is_reusable_and_fulfilled_max_fails_the_process()
{
    for cut in [0, 1] {
        let mut sim = world(u64::MAX, true);
        let first_tick = sim.next_input_id();
        sim.arm_crash(NodeId(0), first_tick, cut).unwrap();
        sim.step().unwrap();
        assert!(sim.pending().is_empty());
        assert_eq!(sim.live_incarnation(NodeId(0)), None);
        let before = sim.rows().len();
        if cut == 0 {
            sim.recover(NodeId(0)).unwrap();
            assert_eq!(sim.rows().len(), before + 1);
            let successor_tick = sim.next_input_id();
            sim.step().unwrap();
            let source = finish(sim);
            let desires: Vec<_> = source.projection.answers[&successor_tick]
                .desires
                .iter()
                .map(|(_, desire)| desire)
                .collect();
            assert_eq!(
                serde_json::to_value(desires).unwrap(),
                json!([
                    {"kind":"save","record":{"record":"campaign_reserved","ballot":[u64::MAX,0]}},
                    {"kind":"send","to":1,"message":{"type":"prepare","ballot":[u64::MAX,0],"from_slot":0}},
                    {"kind":"send","to":2,"message":{"type":"prepare","ballot":[u64::MAX,0],"from_slot":0}},
                    {"kind":"send","to":3,"message":{"type":"prepare","ballot":[u64::MAX,0],"from_slot":0}}
                ])
            );
        } else {
            for _ in 0..2 {
                assert_eq!(
                    sim.recover(NodeId(0)).unwrap_err(),
                    "Multi-Paxos local campaign ballot space exhausted"
                );
                assert_eq!(sim.live_incarnation(NodeId(0)), None);
                let recovery = sim.rows().last().unwrap();
                assert_eq!(recovery.what, "recover");
                assert_eq!(recovery.fields["outcome"], "failed");
                assert_eq!(recovery.fields["incarnation"], 0);
                assert_eq!(recovery.fields["previous_incarnation"], 0);
                assert_eq!(recovery.fields["save_count"], 1);
                assert_eq!(
                    recovery.fields["reason"],
                    "Multi-Paxos local campaign ballot space exhausted"
                );
            }
            assert_eq!(sim.rows().len(), before + 2);
            finish(sim);
        }
    }
}

#[test]
fn native_config_requires_exact_contract_identity_and_valid_membership() {
    let valid = serde_json::to_value(config(true)).unwrap();
    for marker in [
        Value::Null,
        json!("legacy"),
        json!("replacement-without-borrowed-memory/2"),
    ] {
        let mut invalid = valid.clone();
        invalid["contract"] = marker;
        assert!(serde_json::from_value::<Config>(invalid).is_err());
    }
    for field in ["acceptors", "learners", "proposers"] {
        for members in [json!([]), json!([1, 1]), json!([-1, 1])] {
            let mut invalid = valid.clone();
            invalid[field] = members;
            let parsed = serde_json::from_value(invalid).unwrap();
            assert!(
                MultiPaxosNode::restore(NodeId(0), parsed, &[])
                    .err()
                    .unwrap()
                    .contains("membership")
            );
        }
    }
    let mut invalid = config(true);
    invalid.active_proposer = Some(NodeId(9));
    assert!(MultiPaxosNode::restore(NodeId(0), invalid, &[]).is_err());
    assert!(MultiPaxosNode::restore(NodeId(9), config(true), &[]).is_err());
}

#[test]
fn partial_promise_reports_and_queued_clients_are_not_reconstruction_inputs() {
    let mut original = restore(0, config(true), &[]);
    assert_eq!(client(&mut original, json!("unsaved-client")), json!([]));
    tick(&mut original);
    assert_eq!(
        message(
            &mut original,
            0,
            1,
            json!({
                "type":"promise","ballot":[2,0],"from_slot":0,"accepted":[
                    {"slot":0,"ballot":[1,1],"value":"unsaved-report"}
                ]
            })
        ),
        json!([])
    );
    let mut replacement = restore(
        0,
        config(true),
        &[json!({"record":"campaign_reserved","ballot":[2,0]})],
    );
    tick(&mut replacement);
    assert_eq!(
        message(
            &mut replacement,
            0,
            2,
            json!({
                "type":"promise","ballot":[3,0],"from_slot":0,"accepted":[
                    {"slot":0,"ballot":[1,1],"value":"fresh-report"}
                ]
            })
        ),
        json!([])
    );
    assert_eq!(
        message(
            &mut replacement,
            0,
            1,
            json!({
                "type":"promise","ballot":[3,0],"from_slot":0,"accepted":[]
            })
        ),
        json!([])
    );
    assert_eq!(
        client(&mut replacement, json!("fresh-client")),
        json!([
            {"kind":"send","to":1,"message":{"type":"accept","ballot":[3,0],"slot":0,"value":"fresh-report"}},
            {"kind":"send","to":2,"message":{"type":"accept","ballot":[3,0],"slot":0,"value":"fresh-report"}},
            {"kind":"send","to":3,"message":{"type":"accept","ballot":[3,0],"slot":0,"value":"fresh-report"}},
            {"kind":"send","to":1,"message":{"type":"accept","ballot":[3,0],"slot":1,"value":"fresh-client"}},
            {"kind":"send","to":2,"message":{"type":"accept","ballot":[3,0],"slot":1,"value":"fresh-client"}},
            {"kind":"send","to":3,"message":{"type":"accept","ballot":[3,0],"slot":1,"value":"fresh-client"}}
        ])
    );
}

#[test]
fn remote_maximum_without_local_reservation_preserves_the_initial_campaign() {
    let mut cfg = config(true);
    cfg.acceptors = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut node = restore(
        0,
        cfg,
        &[json!({"record":"promised","from_slot":0,"ballot":[u64::MAX,2]})],
    );
    assert_eq!(
        tick(&mut node),
        json!([
            {"kind":"save","record":{"record":"campaign_reserved","ballot":[2,0]}},
            {"kind":"send","to":0,"message":{"type":"prepare","ballot":[2,0],"from_slot":0}},
            {"kind":"send","to":1,"message":{"type":"prepare","ballot":[2,0],"from_slot":0}},
            {"kind":"send","to":2,"message":{"type":"prepare","ballot":[2,0],"from_slot":0}}
        ])
    );
}

#[test]
fn final_round_and_largest_node_identity_remain_exact_and_then_exhaust() {
    let mut cfg = config(true);
    cfg.acceptors = vec![NodeId(i32::MAX)];
    cfg.learners = vec![NodeId(i32::MAX)];
    cfg.proposers = vec![NodeId(i32::MAX)];
    cfg.active_proposer = Some(NodeId(i32::MAX));
    cfg.initial_round = u64::MAX - 1;
    cfg.from_slot = Slot(u64::MAX);
    let records = [
        json!({"record":"campaign_reserved","ballot":[u64::MAX-1,i32::MAX]}),
        json!({"record":"promised","from_slot":u64::MAX,"ballot":[u64::MAX,i32::MAX]}),
        json!({"record":"accepted","slot":u64::MAX,"ballot":[u64::MAX,i32::MAX],"value":null}),
    ];
    let mut node = restore(i32::MAX, cfg.clone(), &records);
    assert_eq!(
        answer(
            &mut node,
            Input::Tick {
                input_id: InputId(0),
                to: NodeId(i32::MAX)
            }
        ),
        json!([
            {"kind":"save","record":{"record":"campaign_reserved","ballot":[u64::MAX,i32::MAX]}},
            {"kind":"send","to":i32::MAX,"message":{
                "type":"prepare","ballot":[u64::MAX,i32::MAX],"from_slot":u64::MAX
            }}
        ])
    );
    assert_eq!(
        message(
            &mut node,
            i32::MAX,
            i32::MAX,
            json!({
                "type":"prepare","ballot":[u64::MAX,i32::MAX],"from_slot":u64::MAX
            })
        ),
        json!([{"kind":"send","to":i32::MAX,"message":{
            "type":"promise","ballot":[u64::MAX,i32::MAX],"from_slot":u64::MAX,
            "accepted":[{"slot":u64::MAX,"ballot":[u64::MAX,i32::MAX],"value":null}]
        }}])
    );
    let mut burned = records.to_vec();
    burned.push(json!({"record":"campaign_reserved","ballot":[u64::MAX,i32::MAX]}));
    assert_eq!(
        MultiPaxosNode::restore(NodeId(i32::MAX), cfg, &burned)
            .err()
            .unwrap(),
        "Multi-Paxos local campaign ballot space exhausted"
    );
}
