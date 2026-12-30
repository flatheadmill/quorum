//! Read the desk's own claims in book order. A claim has to be in
//! this life, but earlier published pages outlive the process.
//! No call to Book::enter, no other desk's log, no final-state oracle.
use quorum::{NodeId, projection::Tape};
use serde_json::{Value, json};
use std::collections::BTreeMap;

// The ticket number is the position among distinct names in order
// of first appearance. A repeated name does not buy another number.
fn expected(prefix: &[&Value], order: Option<&Value>, slot: u64) -> Value {
    let Some(order) = order else {
        return json!({"slot":slot,"ticket":null});
    };
    match prefix.iter().position(|o| o["name"] == order["name"]) {
        Some(i) if prefix[i] != order => json!({"slot":slot,"conflict":order}),
        pos => json!({"slot":slot,"ticket":{"order":order,"number":pos.unwrap_or(prefix.len())+1}}),
    }
}

// Decode the claim independently. A correct-looking page cannot
// excuse extra fields or a malformed tag on its supposed authority.
fn valid_order(raw: &Value) -> bool {
    let Some(order) = raw.as_object() else {
        return false;
    };
    let Some(name) = raw["name"].as_object() else {
        return false;
    };
    order.len() == 2
        && raw["work"].is_string()
        && name.len() == 2
        && raw["name"]["customer"].is_string()
        && raw["name"]["order"].is_u64()
}

pub fn check(t: &Tape) -> Result<(), u64> {
    entries(t).map(|_| ())
}

// Keep the complete claim behind each published position. A no-op,
// repeat or conflict consumes a position too.
pub fn entries(t: &Tape) -> Result<BTreeMap<NodeId, Vec<Value>>, u64> {
    let mut claims = BTreeMap::new();
    let mut books = BTreeMap::<NodeId, Vec<Value>>::new();
    let mut first = BTreeMap::<NodeId, Vec<&Value>>::new();
    let header = t.projection.header.as_ref().unwrap();
    for desk in header
        .nodes
        .iter()
        .filter(|n| n.algorithm == "ticket-desk/1")
    {
        books.insert(desk.node, vec![]);
    }
    for r in &t.rows {
        let f = &r.fields;
        if r.what != "result" || f["outcome"] != "fulfilled" {
            continue;
        }
        let desk = r.get::<NodeId>("node").unwrap();
        let life = r.get::<u64>("incarnation").unwrap();
        let line = r.seq + 1;
        if r.why == "commit" {
            let slot = r.get::<u64>("slot").unwrap();
            let entry = &f["entry"];
            let spec = header.nodes.iter().find(|s| s.node == desk).unwrap();
            let order = match spec.config["protocol"]["algorithm"].as_str() {
                Some("multi-paxos-time/1" | "multi-paxos-time-pull/1") => Some(entry),
                Some("raft-time/1") => match entry.as_array().map(Vec::as_slice) {
                    Some([tag]) if tag == "noop" => None,
                    Some([tag, order]) if tag == "cmd" => Some(order),
                    _ => return Err(line),
                },
                _ => return Err(line),
            };
            if order.is_some_and(|v| !valid_order(v)) {
                return Err(line);
            }
            claims.insert((desk, life, slot), (entry, order));
        }
        if r.why != "save" {
            continue;
        }
        let Some(page) = f["record"].get("published") else {
            continue;
        };
        let book = books.get_mut(&desk).ok_or(line)?;
        let slot = book.len() as u64;
        let (entry, order) = *claims.get(&(desk, life, slot)).ok_or(line)?;
        let prefix = first.entry(desk).or_default();
        if *page != expected(prefix, order, slot) {
            return Err(line);
        }
        if let Some(o) = order
            && !prefix.iter().any(|prior| prior["name"] == o["name"])
        {
            prefix.push(o);
        }
        book.push(entry.clone());
    }
    Ok(books)
}
