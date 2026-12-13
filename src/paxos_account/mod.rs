//! An independent, boundary-indexed account of the bounded Multi-Paxos level.
//!
//! Only the world reader/projection and identity vocabulary are shared with the
//! simulator. Protocol parsing, state reconstruction and evidence joins live
//! here; neither MultiPaxosNode nor replay is an oracle for this report.
mod attempts;
mod evidence;
mod fold;
mod knowledge;
mod learning;
mod origin;
mod presentation;
mod proposer;
mod protocol;
mod replacement;
mod self_check;

use evidence::Evidence;
pub use presentation::human;
use serde_json::{Value, json};

/// Examine original JSONL bytes, retaining the last world-valid prefix on a
/// reader failure. Protocol interpretation faults never truncate this prefix.
pub fn examine(bytes: &[u8]) -> Value {
    let mut e = Evidence::read(bytes);
    // A valid timed world is not evidence for a historical Tick contract.
    if e.projection
        .header
        .as_ref()
        .is_some_and(|h| h.schema == crate::time::SCHEMA)
    {
        return json!({
            "source_sha256": e.source_sha256,
            "world":{"valid_rows":e.rows.len(),"total_rows":e.total_rows,"valid_prefix_bytes":e.valid_prefix_bytes,
                "tail":e.projection.tail(),"account":e.projection.account(),"error":e.world_error,"stopped":e.projection.stopped},
            "coverage":{"status":"unsupported","reason":"legacy Multi-Paxos account requires a Tick contract"}
        });
    }
    e.index();
    let choices = fold::choices(&e);
    let mut obligations = fold::configuration(&e);
    let (agreement, mut observations) = fold::no_conflicts(&e, &choices);
    obligations.extend(agreement);
    let (acceptors, acceptor_observations) = fold::acceptors(&e);
    obligations.extend(acceptors);
    observations.extend(acceptor_observations);
    let mut indexed_attempts = attempts::index(&e);
    let (proposers, proposer_observations) = proposer::evaluate(&e, &mut indexed_attempts);
    obligations.extend(proposers);
    observations.extend(proposer_observations);
    let (receivers, receiver_observations) = learning::evaluate(&e);
    obligations.extend(receivers);
    observations.extend(receiver_observations);
    let (reconstruction, reconstruction_observations) = replacement::evaluate(&e);
    obligations.extend(reconstruction);
    observations.extend(reconstruction_observations);
    let (mut claims, knowledge_observations) = knowledge::evaluate(&e, &choices);
    observations.extend(knowledge_observations);
    let (attempts, attempt_observations) = attempts::finish(&e, &indexed_attempts, &choices);
    observations.extend(attempt_observations);
    let (checks, check_observations) =
        self_check::evaluate(&e, &choices, &obligations, &observations);
    obligations.extend(checks);
    observations.extend(check_observations);
    if e.replacement_report() {
        for obligation in &mut obligations {
            if let Some(node) = obligation["subject"]["node"].as_i64() {
                let boundary = obligation["boundary_line"].as_u64().unwrap() as usize;
                obligation["subject"]["incarnation"] =
                    json!(e.incarnation_at(crate::NodeId(node as i32), boundary));
            }
        }
        for claim in &mut claims {
            let input: crate::InputId =
                serde_json::from_value(claim["assertion"]["input_id"].clone()).unwrap();
            claim["incarnation"] = json!(e.input_incarnation(input));
            for key in ["local_basis", "transitive_support"] {
                if claim[key].is_object() {
                    claim[key]["subject"]["incarnation"] = json!(e.input_incarnation(input));
                }
            }
        }
        for observation in &mut observations {
            if let Some(node) = observation["node"].as_i64()
                && let Some(boundary) = observation["boundary_line"]
                    .as_u64()
                    .or_else(|| observation["line"].as_u64())
            {
                observation["incarnation"] =
                    json!(e.incarnation_at(crate::NodeId(node as i32), boundary as usize));
            }
        }
    }
    obligations.sort_by(|a, b| {
        a["boundary_line"]
            .as_u64()
            .cmp(&b["boundary_line"].as_u64())
            .then_with(|| a["proposition"].as_str().cmp(&b["proposition"].as_str()))
            .then_with(|| a["id"].as_str().cmp(&b["id"].as_str()))
    });
    observations.sort_by(|a, b| {
        a["line"]
            .as_u64()
            .cmp(&b["line"].as_u64())
            .then_with(|| a["kind"].as_str().cmp(&b["kind"].as_str()))
    });
    let nodes=e.projection.header.as_ref().map(|header|header.nodes.iter().map(|spec|json!({
        "node":spec.node,"algorithm":spec.algorithm,
        "contract":if e.config(spec.node).is_some() {"covered"} else if e.claimed.contains(&spec.node) {"malformed"} else {"undeclared"},
        "config":e.config(spec.node),"initial_state_known":e.config(spec.node).is_some(),
        "header_acceptor":e.header_acceptors.contains(&spec.node),
        "limits":if e.config(spec.node).is_some() {"Covered obligations are judged against this declaration, even if a test mutant does not implement it."} else {"Visible records and received evidence remain observable; absence-based protocol conclusions require a declared initial state and contract."}
    })).collect::<Vec<_>>()).unwrap_or_default();
    let mut report = json!({
        "schema_version":1,"account_version":"multi-paxos-account/1",
        "interpretation":"quorum/003_multi_paxos.md@sha256:d8886526fbaa53326c66a9b282a78f7b71de63d4f877bea3de65ebefaf0866d3",
        "source_sha256":e.source_sha256,
        "world":{"valid_rows":e.rows.len(),"total_rows":e.total_rows,"valid_prefix_bytes":e.valid_prefix_bytes,
            "tail":e.projection.tail(),"account":e.projection.account(),"error":e.world_error,"stopped":e.projection.stopped},
        "coverage":{"nodes":nodes,"obligation_families":["configuration","agreement","validity","workload","evidence"],
            "global_quorum_universe":"header.acceptors","header_acceptors":e.header_acceptors,
            "limits":"This account explains the original observed world prefix. Established evidence is not a claim that an inhabitant obeyed the protocol, and unresolved protocol intent is not pending world work."},
        "interpretation_findings":e.findings,
        "choices":choices,"obligations":obligations,"claims":claims,"attempts":attempts,"observations":observations,
        "interpretation_gap_dependencies":evidence::gap_dependencies()
    });
    if e.replacement_report() {
        report["account_version"] = json!("multi-paxos-account/2");
        report["protocol_contract"] = json!("replacement-without-borrowed-memory/1");
        report["interpretation"] = json!("replacement-without-borrowed-memory/1");
        report["coverage"]["incarnations"] = json!(replacement::coverage(&e));
        report["coverage"]["obligation_families"]
            .as_array_mut()
            .unwrap()
            .push(json!("replacement"));
        report["coverage"]["replacement_premise"] = json!(
            "Each supported incarnation starts with empty volatile campaigns, reports, proposal replies, client allowances, FIFO and learner guards, plus the complete projected fulfilled local Save prefix. Historical certificates and sending-incarnation testimony are retained."
        );
        for dependency in report["interpretation_gap_dependencies"]
            .as_array_mut()
            .unwrap()
        {
            dependency["restoration"] = json!(
                "Reconstruction does not repair an unavailable fixed configuration or an unreadable fulfilled durable record. A fulfilled recovery begins a fresh volatile scope; predecessor client, peer and output gaps remain historical and do not taint the successor."
            );
        }
    }
    report
}
