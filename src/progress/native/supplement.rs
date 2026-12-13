//! Lifecycle and wire witnesses, never extra successful progress cells.
use super::{Cell, Facts, Window, fulfilled, line};
use crate::{Incarnation, InputId, NodeId};
use serde_json::{Value, json};

pub(super) fn check(w: &Window, c: &Cell, f: &Facts, report: &mut Value) {
    // The script checker verifies the exact lifecycle controls. Keep their
    // actual continuity and directed-link failures in the host report.
    let failures = report["premises"]["failures"].as_array().unwrap();
    let kinds = failures.iter().map(|x| &x["kind"]).collect::<Vec<_>>();
    let mut proof = json!({});
    let ok = if c.family == "R.grants" {
        json!(kinds) == json!(["directed_link", "continuity", "continuity", "delivery"])
            && grants(w, f, &mut proof)
    } else {
        json!(kinds) == json!(["continuity", "continuity"]) && entries(w, f, &mut proof)
    };
    proof["verified"] = json!(
        ok && w.complete
            && report["setup"]["status"] == "established"
            && report["trace"]["failures"] == json!([])
            && report.get("stop").is_none()
    );
    if c.family == "R.entries" {
        report["open_work"]["status"] = if proof["verified"] == true {
            json!("none")
        } else {
            json!("not_established")
        };
    }
    report["supplement"] = proof;
}

fn grants(w: &Window, f: &Facts, proof: &mut Value) -> bool {
    let [old, new] = f.polls.as_slice() else {
        return false;
    };
    let [ignored] = f.ignored.as_slice() else {
        return false;
    };
    let [e] = f.h.elections.as_slice() else {
        return false;
    };
    let Some(&now) = new.grants.get(&NodeId(2)) else {
        return false;
    };
    let mut rows = vec![];
    for (poll, dispatch, sent, received) in [(old, *ignored, 17, 34), (new, now, 34, 35)] {
        let r = &w.rows[dispatch as usize - 1];
        let Some(s) =
            f.h.sends
                .values()
                .find(|s| f.h.dispatched.get(&s.id) == Some(&dispatch))
        else {
            return false;
        };
        if s.from != NodeId(2)
            || s.to != NodeId(0)
            || s.at != sent
            || r.when != received
            || r.fields["message"]["round"] != json!(poll.round)
            || r.fields["message"]["granted"] != true
        {
            return false;
        }
        rows.push(json!({"request":poll.peers.get(&NodeId(2)),"reply":s.line,"dispatch":dispatch}));
    }
    let late = &w.rows[*ignored as usize - 1];
    let current = &w.rows[now as usize - 1];
    let term = &w.rows[e.term_save as usize - 1];
    proof["grant_paths"] = json!(rows);
    proof["real_election"] = json!(e);
    old.owner == NodeId(0)
        && new.owner == old.owner
        && old.life == Incarnation(0)
        && new.life == Incarnation(1)
        && old.at == 16
        && new.at == 33
        && old.round.token != new.round.token
        && old.round.last == new.round.last
        && old.round.prospective == new.round.prospective
        && old.grants.is_empty()
        && e.owner == NodeId(0)
        && e.term == 1
        && e.life == new.life
        && term.fields["parent_input_id"] == current.fields["input_id"]
        && !w.outcome().iter().any(|r| {
            r.what == "result" && r.fields.get("parent_input_id") == Some(&late.fields["input_id"])
        })
}

fn entries(w: &Window, f: &Facts, proof: &mut Value) -> bool {
    let expected = json!([["noop"],["cmd",null],["cmd",["noop"]],["cmd",{"type":"noop"}]]);
    let leader = NodeId(0);
    let log = &f.at_horizon[&leader].log;
    let commands = w
        .outcome()
        .iter()
        .filter(|r| r.what == "external")
        .filter_map(|r| r.get::<InputId>("input_id").ok())
        .collect::<Vec<_>>();
    if log.len() != 4
        || commands.len() != 3
        || f.noops.len() != 1
        || f.h.clients.len() != 3
        || !f.noops.contains_key(&log[0].client)
        || log[1..].iter().map(|p| p.client).ne(commands)
        || log
            .iter()
            .enumerate()
            .any(|(i, p)| p.slot != i || p.value != expected[i])
    {
        return false;
    }
    proof["placements"] = json!(log);
    let mut targets = vec![];
    for &node in &w.case.members {
        let durable = &f.at_horizon[&node].log;
        if durable.len() != 4
            || durable
                .iter()
                .zip(log)
                .any(|(a, b)| a.client != b.client || a.value != b.value)
        {
            return false;
        }
        let mut wire = vec![];
        if node != leader {
            for p in log {
                let Some(s) = f.h.sends.values().find(|s| {
                    s.from == leader
                        && s.to == node
                        && s.placements.iter().any(|x| x.client == p.client)
                }) else {
                    return false;
                };
                wire.push(s.line);
            }
        }
        for life in 0..=u64::from(node == NodeId(2)) {
            let learned =
                f.h.learned
                    .iter()
                    .filter(|l| l.node == node && l.life == Incarnation(life))
                    .collect::<Vec<_>>();
            if learned
                .iter()
                .map(|l| l.entry.client)
                .ne(log.iter().map(|p| p.client))
            {
                return false;
            }
            targets.push(
                json!({"node":node,"life":life,"wire":wire,"durable":durable,
                "commits":learned.iter().map(|l|l.line).collect::<Vec<_>>()}),
            );
        }
    }
    proof["targets"] = json!(targets);
    // A successor must recover its log, not silently fetch all four entries again.
    let Some(recovery) = w.outcome().iter().find(|r| r.what == "recover") else {
        return false;
    };
    proof["recovery"] = json!(line(recovery));
    !w.outcome().iter().any(|r| {
        line(r) > line(recovery)
            && fulfilled(r, "save")
            && r.fields["node"] == 2
            && matches!(
                r.fields["record"]["record"].as_str(),
                Some("tagged_log_append" | "log_truncate")
            )
    })
}
