use quorum::paxos_account::{examine, human};
use quorum::tape::{self, Header, NodeSpec, WorldConfig};
use quorum::{Context, Input, Node, NodeId, Simulator, Slot, scenarios};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, io, path::Path};

const CONTRACT: &str = "replacement-without-borrowed-memory/1";

fn config(node: i32, learners: &[i32], round: u64) -> Value {
    json!({"contract":CONTRACT,"acceptors":[0],"learners":learners,"proposers":[0],
        "active_proposer":(node==0).then_some(0),"from_slot":0,"initial_round":round,"initial_state":"empty"})
}
fn header(learners: &[i32], round: u64, ticks: bool) -> Header {
    let mut header = Header::new(
        "paxos-account-replacement",
        42,
        WorldConfig {
            base_latency: 1,
            jitter: 0,
            tick_interval: u64::from(ticks),
            deadlock_threshold: 100,
        },
        (0..=learners.iter().copied().max().unwrap_or(0))
            .map(|node| NodeSpec {
                node: NodeId(node),
                algorithm: "multi-paxos".into(),
                config: config(node, learners, round),
            })
            .collect(),
        vec![NodeId(0)],
    );
    header.schema = 2;
    header
}
fn native(learners: &[i32], round: u64, ticks: bool) -> Simulator {
    let mut sim = Simulator::new(
        header(learners, round, ticks),
        Box::new(io::sink()),
        scenarios::factory,
    )
    .unwrap();
    sim.spawn_all().unwrap();
    sim
}
fn report(sim: &Simulator) -> Value {
    let report = examine(&tape::encode(sim.rows()));
    assert!(report["world"]["error"].is_null(), "{report}");
    report
}
fn propositions<'a>(report: &'a Value, name: &str) -> Vec<&'a Value> {
    report["obligations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|p| p["proposition"] == name)
        .collect()
}
fn no_violations(report: &Value) {
    assert!(
        !report["obligations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["verdict"] == "violated"),
        "{report}"
    );
}
fn propose(sim: &mut Simulator, value: &str) {
    sim.client_message(NodeId(0), json!({"type":"propose","value":value}))
        .unwrap();
}
fn certificate_survives(report: &Value) {
    let choices = report["choices"].as_array().unwrap();
    assert_eq!(choices.len(), 1, "{report}");
    assert_eq!(choices[0]["value"], "x");
    assert_eq!(choices[0]["quorum"], 1);
    let old = report["claims"]
        .as_array()
        .unwrap()
        .iter()
        .find(|claim| claim["node"] == 0 && claim["incarnation"] == 0 && claim["kind"] == "commit")
        .unwrap();
    assert_eq!(old["local_basis"]["verdict"], "established", "{old}");
    assert_eq!(old["transitive_support"]["verdict"], "established", "{old}");
    assert_eq!(old["choice_at_boundary"], json!([choices[0]["id"]]));
}

#[derive(Clone, Copy)]
enum Fault {
    Claim,
    Allocate,
    Accepted,
}
struct WrongSuccessor {
    inner: Box<dyn Node>,
    fault: Fault,
}
impl Node for WrongSuccessor {
    fn receive(&mut self, ctx: &mut Context, input: &Input) {
        if matches!(self.fault, Fault::Accepted)
            && let Input::Message { envelope, .. } = input
            && envelope.payload["type"] == "accepted"
        {
            ctx.commit(Slot(0), json!("x"));
        } else if let Input::Client { payload, .. } = input
            && payload["value"] == "probe"
        {
            match self.fault {
                Fault::Claim => ctx.commit(Slot(0), json!("x")),
                Fault::Allocate => ctx.send(
                    NodeId(0),
                    json!({"type":"accept","ballot":[2,0],"slot":0,"value":"y"}),
                ),
                Fault::Accepted => self.inner.receive(ctx, input),
            }
        } else {
            self.inner.receive(ctx, input);
        }
    }
}
fn faulty(fault: Fault, target_construction: usize, horizon: u64) -> Simulator {
    let mut constructions = BTreeMap::<NodeId, usize>::new();
    let mut sim = Simulator::new(
        header(&[1], 1, true),
        Box::new(io::sink()),
        move |spec, saves| {
            let count = constructions.entry(spec.node).or_default();
            *count += 1;
            let inner = scenarios::factory(spec, saves)?;
            if spec.node == NodeId(0) && *count == target_construction {
                Ok(Box::new(WrongSuccessor { inner, fault }) as Box<dyn Node>)
            } else {
                Ok(inner)
            }
        },
    )
    .unwrap();
    sim.spawn_all().unwrap();
    propose(&mut sim, "x");
    sim.run(horizon).unwrap();
    sim
}

#[test]
fn predecessor_receipts_do_not_license_a_replacement_claim() {
    let mut sim = faulty(Fault::Claim, 2, 5);
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    propose(&mut sim, "probe");
    sim.finalize("horizon").unwrap();
    let report = report(&sim);
    certificate_survives(&report);
    let bad = report["claims"]
        .as_array()
        .unwrap()
        .iter()
        .find(|claim| claim["node"] == 0 && claim["incarnation"] == 1)
        .unwrap();
    assert_eq!(bad["local_basis"]["verdict"], "violated", "{bad}");
    assert_eq!(bad["transitive_support"]["verdict"], "violated", "{bad}");
    assert_eq!(
        bad["choice_at_boundary"],
        report["claims"][0]["choice_at_boundary"]
    );
    assert!(
        propositions(&report, "receiver_conformance")
            .iter()
            .any(|p| p["subject"]["incarnation"] == 1 && p["verdict"] == "violated")
    );
}

#[test]
fn predecessor_client_allowance_does_not_license_fresh_allocation() {
    let mut sim = faulty(Fault::Allocate, 3, 5);
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    // This client reaches the middle lifetime but no Tick lets it activate.
    propose(&mut sim, "y");
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    sim.run(8).unwrap();
    propose(&mut sim, "probe");
    sim.finalize("horizon").unwrap();
    let report = report(&sim);
    certificate_survives(&report);
    let bad = report["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|attempt| attempt["incarnation"] == 2 && attempt["value"] == "y")
        .unwrap();
    assert_eq!(bad["origin"]["kind"], "fresh", "{bad}");
    assert_eq!(
        bad["origin"]["client_count"],
        json!({"available":0,"allocated":1,"certain":true})
    );
    assert!(
        propositions(&report, "fresh_origin_count")
            .iter()
            .any(|p| p["subject"]["incarnation"] == 2 && p["verdict"] == "violated")
    );
    assert!(
        propositions(&report, "phase2_gate")
            .iter()
            .any(|p| p["subject"]["incarnation"] == 2 && p["verdict"] == "established")
    );
    let lifetimes: Vec<_> = report["coverage"]["incarnations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|life| life["node"] == 0)
        .collect();
    assert_eq!(lifetimes.len(), 3);
    assert_eq!(
        lifetimes[1]["durable_prefix"],
        lifetimes[2]["durable_prefix"]
    );
    assert_eq!(lifetimes[2]["durable_prefix"].as_array().unwrap().len(), 3);
    assert_eq!(lifetimes[2]["volatile_state"], "empty");
}

#[test]
fn delayed_old_chosen_teaches_a_successor_through_original_sender_lifetime() {
    let mut sim = native(&[0], 1, true);
    propose(&mut sim, "x");
    sim.run(5).unwrap();
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    sim.run(6).unwrap();
    sim.finalize("horizon").unwrap();
    let report = report(&sim);
    no_violations(&report);
    certificate_survives(&report);
    let relearn = report["claims"]
        .as_array()
        .unwrap()
        .iter()
        .find(|claim| claim["kind"] == "commit" && claim["incarnation"] == 1)
        .unwrap();
    assert_eq!(relearn["local_basis"]["verdict"], "established");
    assert_eq!(relearn["transitive_support"]["verdict"], "established");
    assert_eq!(relearn["ballot_paths"][0]["kind"], "chosen");
    let source = relearn["ballot_paths"][0]["source"]["attempt_line"]
        .as_u64()
        .unwrap() as usize;
    assert_eq!(sim.rows()[source - 1].fields["incarnation"], 0);
    assert!(sim.rows().iter().any(|row| row.what == "result"
        && row.why == "commit"
        && row.fields["incarnation"] == 1
        && row.fields["classification"] == "relearning"));
}

#[test]
fn reservation_cuts_burn_only_fulfilled_identities_and_keep_recovery_coverage() {
    for (cut, next_round, save_count) in [(0, 7, 0), (1, 8, 1), (2, 8, 1)] {
        let mut sim = native(&[0], 7, true);
        let input = sim.next_input_id();
        sim.arm_crash(NodeId(0), input, cut).unwrap();
        sim.run(1).unwrap();
        sim.recover(NodeId(0)).unwrap();
        sim.run(2).unwrap();
        sim.finalize("horizon").unwrap();
        let report = report(&sim);
        no_violations(&report);
        let life = report["coverage"]["incarnations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|life| life["node"] == 0 && life["incarnation"] == 1)
            .unwrap();
        assert_eq!(life["supported"], true);
        assert_eq!(life["durable_prefix"].as_array().unwrap().len(), save_count);
        let reservation = sim
            .rows()
            .iter()
            .find(|row| {
                row.what == "result"
                    && row.why == "save"
                    && row.fields["incarnation"] == 1
                    && row.fields["record"]["record"] == "campaign_reserved"
            })
            .unwrap();
        assert_eq!(
            reservation.fields["record"]["ballot"],
            json!([next_round, 0])
        );
        assert!(
            propositions(&report, "activation")
                .iter()
                .all(|p| p["verdict"] == "established")
        );
        assert!(
            propositions(&report, "reservation_before_prepare")
                .iter()
                .all(|p| p["verdict"] == "established")
        );
    }
}

#[test]
fn unreserved_maximum_is_usable_but_fulfilled_maximum_fails_reconstruction() {
    for cut in [0, 1] {
        let mut sim = native(&[0], u64::MAX, true);
        let input = sim.next_input_id();
        sim.arm_crash(NodeId(0), input, cut).unwrap();
        sim.run(1).unwrap();
        if cut == 0 {
            sim.recover(NodeId(0)).unwrap();
            sim.run(2).unwrap();
        } else {
            assert_eq!(
                sim.recover(NodeId(0)).unwrap_err(),
                "Multi-Paxos local campaign ballot space exhausted"
            );
            assert!(sim.live_incarnation(NodeId(0)).is_none());
        }
        sim.finalize("horizon").unwrap();
        let report = report(&sim);
        no_violations(&report);
        if cut == 1 {
            assert_eq!(
                propositions(&report, "ballot_exhaustion")[0]["verdict"],
                "established"
            );
            assert_eq!(
                report["coverage"]["incarnations"].as_array().unwrap().len(),
                1
            );
        }
    }
}

#[test]
fn client_only_traffic_never_activates_and_repeated_ticks_do_not_retry() {
    let mut client_only = native(&[0], 1, false);
    propose(&mut client_only, "x");
    client_only.run(3).unwrap();
    client_only.finalize("horizon").unwrap();
    {
        let report = report(&client_only);
        no_violations(&report);
        assert_eq!(report["account_version"], "multi-paxos-account/2");
        assert_eq!(report["protocol_contract"], CONTRACT);
        assert!(human(&report).contains(CONTRACT));
        assert!(propositions(&report, "campaign_reservation").is_empty());
        assert_eq!(
            propositions(&report, "client_activation")[0]["verdict"],
            "established"
        );
    }
    let mut ticking = native(&[0], 1, true);
    ticking.run(3).unwrap();
    let report = report(&ticking);
    no_violations(&report);
    assert_eq!(propositions(&report, "campaign_reservation").len(), 1);
    assert_eq!(propositions(&report, "activation").len(), 3);
}

struct Script {
    reserve: bool,
    legacy: bool,
}
impl Node for Script {
    fn receive(&mut self, ctx: &mut Context, input: &Input) {
        if matches!(input, Input::Tick { .. }) {
            if self.reserve {
                ctx.save(json!({"record":"campaign_reserved","ballot":[1,0]}));
            }
            ctx.send(
                NodeId(0),
                json!({"type":"prepare","ballot":[1,0],"from_slot":0}),
            );
        } else if !self.legacy && matches!(input, Input::Client { .. }) {
            ctx.save(json!({"record":"campaign_reserved","ballot":[1,0]}));
            ctx.send(
                NodeId(0),
                json!({"type":"prepare","ballot":[1,0],"from_slot":0}),
            );
        }
    }
}
fn scripted(declaration: Option<Value>, reserve: bool, ticks: bool, legacy: bool) -> Simulator {
    let mut h = header(&[0], 1, ticks);
    if let Some(declaration) = declaration {
        h.nodes[0].config = declaration;
    }
    let mut sim = Simulator::new(h, Box::new(io::sink()), move |_, _| {
        Ok(Box::new(Script { reserve, legacy }))
    })
    .unwrap();
    sim.spawn_all().unwrap();
    sim
}

#[test]
fn strict_protocol_selection_is_independent_of_world_schema_and_record_absence() {
    let mut legacy = config(0, &[0], 1);
    legacy.as_object_mut().unwrap().remove("contract");
    let mut old = scripted(Some(legacy), false, true, true);
    old.run(1).unwrap();
    let old_report = report(&old);
    assert_eq!(old_report["account_version"], "multi-paxos-account/1");
    assert!(old_report.get("protocol_contract").is_none());
    assert_eq!(
        propositions(&old_report, "activation")[0]["verdict"],
        "established"
    );
    assert!(propositions(&old_report, "reservation_before_prepare").is_empty());
    old.crash(NodeId(0)).unwrap();
    old.recover(NodeId(0)).unwrap();
    let unsupported = report(&old);
    assert_eq!(
        propositions(&unsupported, "reconstruction")[0]["verdict"],
        "indeterminate"
    );
    assert!(
        unsupported["interpretation_findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|finding| finding["kind"] == "unsupported_recovery")
    );

    let mut new = scripted(None, false, true, true);
    new.run(1).unwrap();
    let new_report = report(&new);
    assert_eq!(new_report["account_version"], "multi-paxos-account/2");
    assert_eq!(
        propositions(&new_report, "reservation_before_prepare")[0]["verdict"],
        "violated"
    );
    assert_eq!(
        propositions(&new_report, "activation")[0]["verdict"],
        "violated"
    );
    for marker in [Value::Null, json!("unknown/1"), json!(1)] {
        let mut invalid = config(0, &[0], 1);
        invalid["contract"] = marker;
        let sim = scripted(Some(invalid), false, false, true);
        let report = report(&sim);
        assert_eq!(report["coverage"]["nodes"][0]["contract"], "malformed");
    }
}

#[test]
fn legacy_recovery_with_a_replacement_declaration_remains_reportable_not_reconstructed() {
    let mut sim = native(&[0], 1, false);
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("target/replacement-evidence/account-regressions");
    fs::create_dir_all(&directory).unwrap();
    for (name, schema, replacement) in [
        ("schema1-new-contract-recovery", 1, true),
        ("schema1-old-contract-recovery", 1, false),
        ("schema2-new-contract-recovery", 2, true),
    ] {
        let mut rows = sim.rows().to_vec();
        rows[0].fields.insert("schema".into(), json!(schema));
        if !replacement {
            for node in rows[0]
                .fields
                .get_mut("nodes")
                .unwrap()
                .as_array_mut()
                .unwrap()
            {
                node["config"].as_object_mut().unwrap().remove("contract");
            }
        }
        if schema == 1 {
            for row in &mut rows[1..] {
                row.fields.retain(|key, _| key == "node");
                if row.what == "recover" {
                    row.fields.insert("model".into(), json!("retained_state"));
                }
            }
        }
        let bytes = tape::encode(&rows);
        let source = quorum::projection::Tape::read(&bytes).unwrap();
        for end in 0..=rows.len() {
            quorum::projection::Projection::from_rows(&rows[..end]).unwrap();
        }
        let report = examine(&bytes);
        assert_eq!(report["source_sha256"], source.sha256);
        assert_eq!(report["world"]["valid_rows"], 4);
        assert!(report["world"]["error"].is_null(), "{report}");
        assert_eq!(report["world"]["tail"], "between_turns");
        assert!(report["choices"].as_array().unwrap().is_empty());
        assert!(report["claims"].as_array().unwrap().is_empty());
        let reconstruction = propositions(&report, "reconstruction");
        let text = human(&report);
        if schema == 1 && replacement {
            assert_eq!(report["account_version"], "multi-paxos-account/2");
            assert_eq!(reconstruction.len(), 1);
            assert_eq!(reconstruction[0]["verdict"], "indeterminate");
            assert_eq!(reconstruction[0]["boundary_line"], 4);
            assert_eq!(reconstruction[0]["subject"]["model"], "retained_state");
            assert_eq!(reconstruction[0]["gaps"], json!(["recovery:0:4"]));
            let findings = report["interpretation_findings"].as_array().unwrap();
            assert_eq!(findings.len(), 1);
            assert_eq!(findings[0]["kind"], "unsupported_recovery");
            assert_eq!(findings[0]["occurrence_lines"], json!([4]));
            assert!(
                !report["observations"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|observation| observation["kind"] == "reconstruction_evidence")
            );
            let lives = report["coverage"]["incarnations"].as_array().unwrap();
            assert_eq!(lives.len(), 1);
            assert_eq!(lives[0]["end_line"], 3);
            assert!(text.contains("reconstruction"));
        } else {
            assert!(
                report["interpretation_findings"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            no_violations(&report);
            if replacement {
                assert_eq!(report["account_version"], "multi-paxos-account/2");
                assert_eq!(reconstruction.len(), 1);
                assert_eq!(reconstruction[0]["verdict"], "established");
                assert_eq!(
                    report["coverage"]["incarnations"].as_array().unwrap().len(),
                    2
                );
            } else {
                assert_eq!(report["account_version"], "multi-paxos-account/1");
                assert!(reconstruction.is_empty());
            }
        }
        fs::write(directory.join(format!("{name}.jsonl")), bytes).unwrap();
        fs::write(
            directory.join(format!("{name}.report.json")),
            serde_json::to_vec_pretty(&report).unwrap(),
        )
        .unwrap();
        fs::write(directory.join(format!("{name}.human.txt")), text).unwrap();
    }
}

#[test]
fn a_client_cannot_reserve_or_prepare_and_a_later_tick_cannot_reuse_a_reservation() {
    let mut client = scripted(None, false, false, false);
    propose(&mut client, "x");
    {
        let report = report(&client);
        assert_eq!(
            propositions(&report, "client_activation")[0]["verdict"],
            "violated"
        );
        assert_eq!(
            propositions(&report, "reservation_activation")[0]["verdict"],
            "violated"
        );
    }
    let mut retry = scripted(None, true, true, true);
    retry.run(2).unwrap();
    let report = report(&retry);
    assert!(
        propositions(&report, "campaign_reservation")
            .iter()
            .any(|p| p["verdict"] == "violated")
    );
    assert!(
        propositions(&report, "activation")
            .iter()
            .any(|p| p["verdict"] == "violated")
    );
}

#[test]
fn new_receipts_of_old_accepted_are_testimony_not_successor_proposal_authority() {
    let mut sim = faulty(Fault::Accepted, 2, 4);
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    sim.run(5).unwrap();
    sim.finalize("horizon").unwrap();
    let report = report(&sim);
    assert_eq!(report["choices"].as_array().unwrap().len(), 1);
    let claim = report["claims"]
        .as_array()
        .unwrap()
        .iter()
        .find(|claim| claim["kind"] == "commit" && claim["incarnation"] == 1)
        .unwrap();
    assert_eq!(claim["local_basis"]["verdict"], "established");
    assert_eq!(claim["transitive_support"]["verdict"], "established");
    assert!(
        propositions(&report, "receiver_conformance")
            .iter()
            .any(|p| p["subject"]["incarnation"] == 1 && p["verdict"] == "violated")
    );
    let original = report["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|attempt| attempt["incarnation"] == 0)
        .unwrap();
    assert!(original["other_replies"].as_array().unwrap().iter().any(
        |reply| reply["classification"] == "other_incarnation"
            && reply["from_incarnation"] == 0
            && reply["to_incarnation"] == 1
    ));
}

#[test]
fn repeated_lifetimes_recover_the_entire_accumulating_reservation_history() {
    let mut sim = native(&[0], 1, true);
    sim.run(1).unwrap();
    for horizon in [2, 3] {
        sim.crash(NodeId(0)).unwrap();
        sim.recover(NodeId(0)).unwrap();
        sim.run(horizon).unwrap();
    }
    sim.finalize("horizon").unwrap();
    let report = report(&sim);
    no_violations(&report);
    let reservations: Vec<_> = sim
        .rows()
        .iter()
        .filter(|row| {
            row.what == "result"
                && row.why == "save"
                && row.fields["record"]["record"] == "campaign_reserved"
        })
        .map(|row| row.fields["record"]["ballot"].clone())
        .collect();
    assert_eq!(
        reservations,
        json!([[1, 0], [2, 0], [3, 0]]).as_array().unwrap().to_vec()
    );
    let lives = report["coverage"]["incarnations"].as_array().unwrap();
    assert_eq!(lives.len(), 3);
    assert_eq!(lives[1]["durable_prefix"].as_array().unwrap().len(), 1);
    assert_eq!(lives[2]["durable_prefix"].as_array().unwrap().len(), 3);
    assert!(
        lives
            .iter()
            .all(|life| life["supported"] == true && life["volatile_state"] == "empty")
    );
}

struct RemoteMaximum;
impl Node for RemoteMaximum {
    fn receive(&mut self, ctx: &mut Context, input: &Input) {
        if matches!(input, Input::Client { .. }) {
            ctx.send(
                NodeId(0),
                json!({"type":"prepare","ballot":[u64::MAX,1],"from_slot":0}),
            );
        }
    }
}

#[test]
fn a_remote_maximum_promise_does_not_exhaust_local_reservations() {
    let mut h = header(&[0], 1, false);
    h.nodes[0].config["proposers"] = json!([0, 1]);
    h.nodes.push(NodeSpec {
        node: NodeId(1),
        algorithm: "remote-maximum-script".into(),
        config: json!({}),
    });
    let mut sim = Simulator::new(h, Box::new(io::sink()), |spec, saves| {
        if spec.node == NodeId(1) {
            Ok(Box::new(RemoteMaximum) as Box<dyn Node>)
        } else {
            scenarios::factory(spec, saves)
        }
    })
    .unwrap();
    sim.spawn_all().unwrap();
    sim.client_message(NodeId(1), Value::Null).unwrap();
    sim.run(1).unwrap();
    sim.crash(NodeId(0)).unwrap();
    sim.recover(NodeId(0)).unwrap();
    sim.finalize("horizon").unwrap();
    let report = report(&sim);
    no_violations(&report);
    assert_eq!(
        propositions(&report, "reconstruction")[0]["verdict"],
        "established"
    );
    assert!(propositions(&report, "ballot_exhaustion").is_empty());
    assert_eq!(
        report["coverage"]["incarnations"][1]["durable_prefix"][0]["ballot"],
        json!([u64::MAX, 1])
    );
}

#[test]
fn a_successor_cannot_reuse_a_predecessors_fulfilled_but_unsent_reservation() {
    let mut sim = scripted(None, true, true, true);
    let input = sim.next_input_id();
    sim.arm_crash(NodeId(0), input, 1).unwrap();
    sim.run(1).unwrap();
    sim.recover(NodeId(0)).unwrap();
    sim.run(2).unwrap();
    sim.finalize("horizon").unwrap();
    let report = report(&sim);
    assert!(
        propositions(&report, "campaign_reservation")
            .iter()
            .any(|p| p["subject"]["incarnation"] == 1 && p["verdict"] == "violated")
    );
    assert!(
        propositions(&report, "activation")
            .iter()
            .any(|p| p["subject"]["incarnation"] == 1 && p["verdict"] == "violated")
    );
    assert_eq!(
        report["coverage"]["incarnations"][1]["durable_prefix"],
        json!([{"record":"campaign_reserved","ballot":[1,0]}])
    );
}

struct MalformedSave;
impl Node for MalformedSave {
    fn receive(&mut self, ctx: &mut Context, input: &Input) {
        if matches!(input, Input::Client { .. }) {
            ctx.save(json!({"record":"not_a_protocol_record"}));
        }
    }
}

#[test]
fn malformed_fulfilled_records_require_witnessed_construction_failure() {
    let mut sim = Simulator::new(
        header(&[0], 1, false),
        Box::new(io::sink()),
        |spec, saves| {
            if saves.is_empty() {
                Ok(Box::new(MalformedSave) as Box<dyn Node>)
            } else {
                scenarios::factory(spec, saves)
            }
        },
    )
    .unwrap();
    sim.spawn_all().unwrap();
    propose(&mut sim, "x");
    sim.crash(NodeId(0)).unwrap();
    assert!(sim.recover(NodeId(0)).is_err());
    assert!(sim.live_incarnation(NodeId(0)).is_none());
    sim.finalize("horizon").unwrap();
    let report = report(&sim);
    assert_eq!(
        propositions(&report, "durable_prefix")[0]["verdict"],
        "violated"
    );
    assert_eq!(
        propositions(&report, "reconstruction")[0]["verdict"],
        "established"
    );
    assert_eq!(
        report["coverage"]["incarnations"].as_array().unwrap().len(),
        1
    );
}

#[test]
fn installing_any_successor_after_local_exhaustion_is_a_known_violation() {
    let mut sim = Simulator::new(
        header(&[0], u64::MAX, true),
        Box::new(io::sink()),
        |spec, saves| {
            if saves.is_empty() {
                scenarios::factory(spec, saves)
            } else {
                Ok(Box::new(Script {
                    reserve: false,
                    legacy: true,
                }) as Box<dyn Node>)
            }
        },
    )
    .unwrap();
    sim.spawn_all().unwrap();
    let input = sim.next_input_id();
    sim.arm_crash(NodeId(0), input, 1).unwrap();
    sim.run(1).unwrap();
    sim.recover(NodeId(0)).unwrap();
    sim.run(2).unwrap();
    sim.finalize("horizon").unwrap();
    let report = report(&sim);
    assert_eq!(
        propositions(&report, "ballot_exhaustion")[0]["verdict"],
        "violated"
    );
    assert_eq!(
        propositions(&report, "reconstruction")[0]["verdict"],
        "violated"
    );
    assert!(
        propositions(&report, "activation")
            .iter()
            .any(|p| p["subject"]["incarnation"] == 1 && p["verdict"] == "violated")
    );
}
