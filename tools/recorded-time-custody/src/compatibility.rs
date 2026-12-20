//! Project one no-crash capture onto a *sealed* schema-one tape.
//! This is a byte comparison, not a replacement for replay or the account.
use super::*;

const CONTRACT: &str = "replacement-without-borrowed-memory/1";

fn original() -> V {
    json!({
        "crate_name":"quorum", "version":"0.1.0", "dirty":false,
        "revision":"a181ae71b12ded560a47cb5f880b9888e04a2e6a",
        "source_sha256":"931be38d0f071cfa2ac22fd1aef6556855d6ff54b309c3a5153f621dabf7ffdc"
    })
}

fn exact(v: &V, keys: &[&str]) -> bool {
    v.as_object()
        .is_some_and(|m| m.len() == keys.len() && keys.iter().all(|k| m.contains_key(*k)))
}

fn headers(old: &V, new: &V, implementation: &V) -> R<()> {
    let keys = [
        "seq",
        "when",
        "who",
        "what",
        "why",
        "acceptors",
        "clock",
        "implementation",
        "nodes",
        "scenario",
        "schema",
        "seed",
        "world",
    ];
    require!(
        exact(old, &keys) && exact(new, &keys),
        "header field set changed"
    );
    require!(old["schema"] == 1, "reference is not accepted schema one");
    require!(new["schema"] == 2, "replacement capture is not schema two");
    require!(new["seed"].is_u64(), "seed outside u64");
    require!(
        old["implementation"] == original(),
        "reference build identity changed"
    );
    require!(
        &new["implementation"] == implementation,
        "capture does not identify current build sources"
    );
    for k in keys {
        if !matches!(k, "schema" | "implementation" | "nodes") {
            require!(old[k] == new[k], "header changed outside allowlist: {k}");
        }
    }
    let before = old["nodes"].as_array().ok_or("missing old nodes")?;
    let after = new["nodes"].as_array().ok_or("missing new nodes")?;
    require!(before.len() == after.len(), "node membership changed");
    for (a, b) in before.iter().zip(after) {
        let fields = ["node", "algorithm", "config"];
        require!(
            exact(a, &fields) && exact(b, &fields),
            "node declaration fields changed"
        );
        require!(a["node"] == b["node"], "node identity changed");
        node_id(&b["node"])?;
        require!(a["algorithm"] == b["algorithm"], "algorithm changed");
        let mut expected = a["config"].clone();
        if a["algorithm"] == "multi-paxos" {
            require!(
                expected.get("contract").is_none(),
                "old declaration unexpectedly has a replacement contract"
            );
            expected
                .as_object_mut()
                .ok_or("invalid node config")?
                .insert("contract".into(), json!(CONTRACT));
        }
        require!(
            expected == b["config"],
            "configuration changed outside contract declaration"
        );
    }
    Ok(())
}

fn first_life(row: &mut V, removed: &mut BTreeMap<&'static str, usize>) -> R<()> {
    let what = field(row, "what")?;
    let why = field(row, "why")?;
    require!(
        !matches!(what, "arm_crash" | "crash" | "recover"),
        "no-crash comparison received lifecycle changes"
    );
    let dispatch = matches!(what, "arrive" | "dispatch") && why == "message";
    let from = dispatch
        || (what == "drop" && why == "message")
        || (matches!(what, "attempt" | "result") && why == "send");
    let incarnation = matches!(
        what,
        "spawn" | "dispatch" | "desire" | "close" | "attempt" | "result"
    );
    let spawn = what == "spawn";
    let commit = what == "result" && why == "commit";
    let mut take = |k: &'static str, name| -> R<V> {
        *removed.entry(name).or_default() += 1;
        row.as_object_mut()
            .and_then(|r| r.remove(k))
            .ok_or_else(|| format!("missing required field '{k}'").into())
    };
    for (needed, k) in [
        (incarnation, "incarnation"),
        (from, "from_incarnation"),
        (dispatch, "to_incarnation"),
    ] {
        if needed {
            require!(
                take(k, k)? == 0,
                "nontrivial {k} on {}/{}",
                field(row, "what")?,
                field(row, "why")?
            );
        }
    }
    if spawn {
        require!(
            take("input_id", "spawn.input_id")?.is_null(),
            "spawn names an active input"
        );
        require!(
            take("abandoned_desires", "spawn.abandoned_desires")? == json!([]),
            "spawn abandons desires"
        );
    }
    if commit {
        require!(
            take("classification", "commit_result.classification")? == "first_claim",
            "no-crash claim is not a first claim"
        );
    }
    require!(
        row["what"] != "finalize" || row["account"].get("crash_arm").is_none(),
        "pending arm cannot be normalized away"
    );
    Ok(())
}

fn node_id(value: &V) -> R<i32> {
    value
        .as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .ok_or_else(|| "node outside i32".into())
}

type Turn = (i32, u64);
fn turn(r: &V, input: &str) -> R<Turn> {
    Ok((node_id(&r["node"])?, r[input].as_u64().ok_or("bad input")?))
}
fn reservation(
    r: &V,
    nodes: &[V],
    ticks: &BTreeMap<i32, (u64, u64)>,
    counts: &BTreeMap<Turn, u64>,
) -> R<(u64, Turn)> {
    let what = field(r, "what")?;
    let record = &r["record"];
    let ballot_error = "reservation is not the declared initial ballot";
    require!(
        exact(record, &["record", "ballot"]),
        "reservation grammar changed"
    );
    require!(record["ballot"][1] == r["node"], "{ballot_error}");
    let bad = "reservation identity or time is not an integer";
    let node = node_id(&r["node"])?;
    let parent = r["parent_input_id"].as_u64().ok_or(bad)?;
    let id = r["desire_id"].as_u64().ok_or(bad)?;
    let when = r["when"].as_u64().ok_or(bad)?;
    let spec = nodes
        .iter()
        .find(|s| s["node"] == node)
        .ok_or("unknown reservation node")?;
    let config = &spec["config"];
    require!(
        spec["algorithm"] == "multi-paxos" && config["contract"] == CONTRACT,
        "reservation is outside the declared contract"
    );
    require!(
        config["active_proposer"] == node
            && config["proposers"]
                .as_array()
                .is_some_and(|p| p.contains(&r["node"])),
        "inactive proposer reserved a campaign"
    );
    require!(
        config["initial_round"].is_u64()
            && record["ballot"] == json!([config["initial_round"], node]),
        "{ballot_error}"
    );
    let &(first, time) = ticks
        .get(&node)
        .ok_or("reservation is not owned by the first Tick")?;
    require!(
        first == parent,
        "reservation is not owned by the first Tick"
    );
    let key = (node, parent);
    require!(
        what != "desire" || counts.get(&key) == Some(&1),
        "reservation was not the first desire"
    );
    let mut fields = vec![
        "seq",
        "when",
        "who",
        "what",
        "why",
        "node",
        "parent_input_id",
        "desire_id",
        "record",
    ];
    if what == "result" {
        fields.extend(["outcome", "reason"]);
    }
    require!(exact(r, &fields), "reservation row has unapproved fields");
    let who = if what == "desire" {
        format!("node:{node}")
    } else {
        "bench".into()
    };
    require!(r["who"] == who, "reservation actor changed");
    require!(time == when, "reservation crossed its first-Tick boundary");
    if what == "result" {
        require!(
            r["outcome"] == "fulfilled" && r["reason"].is_null(),
            "reservation was not fulfilled"
        );
    }
    Ok((id, key))
}

// First establish the complete cut set. A single pass that renumbered at
// the first Save could hide an unfulfilled reservation or a dangling parent.
struct Cut {
    ids: BTreeSet<u64>,
    turns: BTreeSet<Turn>,
    retained: BTreeMap<u64, usize>,
}
fn reservations(rows: &[V], nodes: &[V]) -> R<Cut> {
    let mut ticks = BTreeMap::new();
    let mut counts = BTreeMap::new();
    let mut closed = BTreeSet::new();
    let mut triples: BTreeMap<u64, Vec<(&str, Turn)>> = BTreeMap::new();
    let mut desires = 0u64;
    for r in rows {
        let what = field(r, "what")?;
        let why = field(r, "why")?;
        match (what, why) {
            ("dispatch", "tick") => {
                let to = node_id(&r["to"])?;
                ticks.entry(to).or_insert((
                    r["input_id"].as_u64().ok_or("invalid tick input")?,
                    r["when"].as_u64().ok_or("invalid tick time")?,
                ));
            }
            ("desire", _) => {
                require!(
                    r["desire_id"] == desires,
                    "desire identities are not consecutive"
                );
                desires += 1;
                *counts.entry(turn(r, "parent_input_id")?).or_insert(0) += 1;
            }
            ("close", _) => {
                let key = turn(r, "input_id")?;
                require!(
                    r["count"] == *counts.get(&key).unwrap_or(&0),
                    "close count does not describe the whole answer"
                );
                closed.insert(key);
            }
            _ => {}
        }
        if matches!(what, "desire" | "attempt" | "result")
            && why == "save"
            && r["record"]["record"] == "campaign_reserved"
        {
            let (id, key) = reservation(r, nodes, &ticks, &counts)?;
            triples.entry(id).or_default().push((what, key));
        }
    }
    let mut owners = BTreeSet::new();
    let mut turns = BTreeSet::new();
    for triple in triples.values() {
        let [("desire", key), ("attempt", attempt), ("result", result)] = triple.as_slice() else {
            return Err("reservation is not a complete desire/attempt/result triple".into());
        };
        require!(
            owners.insert(key.0),
            "more than one reservation for an uncrashed proposer"
        );
        // Every record was already checked against this node's one initial ballot.
        require!(
            attempt == key && result == key,
            "reservation ancestry changed"
        );
        require!(closed.contains(key), "reservation answer did not close");
        turns.insert(*key);
    }
    let mut active = BTreeSet::new();
    for spec in nodes {
        let node = node_id(&spec["node"])?;
        if spec["algorithm"] == "multi-paxos"
            && spec["config"]["active_proposer"] == node
            && ticks.contains_key(&node)
        {
            active.insert(node);
        }
    }
    require!(
        owners == active,
        "missing or excess first-Tick reservations"
    );
    let ids: BTreeSet<_> = triples.into_keys().collect();
    let retained = (0..desires)
        .filter(|id| !ids.contains(id))
        .enumerate()
        .map(|(new, old)| (old, new))
        .collect();
    Ok(Cut {
        ids,
        turns,
        retained,
    })
}

impl Cut {
    fn renumber(&self, id: &mut V) -> R<()> {
        let before = id
            .as_u64()
            .ok_or("pending desire identity is not an integer")?;
        *id = json!(
            self.retained
                .get(&before)
                .ok_or_else(|| format!("reference to absent or removed desire: {before}"))?
        );
        Ok(())
    }

    fn retain(&self, row: &mut V) -> R<bool> {
        for k in ["desire_id", "parent_desire_id"] {
            require!(row.get(k).is_none_or(V::is_u64), "{k} is not an integer");
        }
        match field(row, "what")? {
            "desire" | "attempt" | "result"
                if self
                    .ids
                    .contains(&row["desire_id"].as_u64().ok_or("missing desire_id")?) =>
            {
                return Ok(false);
            }
            "close" if self.turns.contains(&turn(row, "input_id")?) => {
                row["count"] = json!(
                    row["count"]
                        .as_u64()
                        .and_then(|n| n.checked_sub(1))
                        .ok_or("empty reservation answer")?
                );
            }
            "finalize" => {
                for k in ["unreached_desires", "open_attempts"] {
                    let list = row
                        .get_mut("account")
                        .and_then(|a| a.get_mut(k))
                        .and_then(V::as_array_mut)
                        .ok_or("missing pending desires")?;
                    for id in list {
                        self.renumber(id)?;
                    }
                }
            }
            _ => {}
        }
        for k in ["desire_id", "parent_desire_id"] {
            if let Some(id) = row.get_mut(k) {
                self.renumber(id)?;
            }
        }
        Ok(true)
    }
}

type KeyOrder = Vec<Vec<String>>;

// Value sorts maps, overwrites duplicate keys and reads the integer token
// -0 as a float. Recover those lexical distinctions while we still have
// the original bytes. Validate first; never turn invalid JSON into a row.
fn decode(raw: &[u8]) -> R<(V, KeyOrder)> {
    let mut line = raw.strip_suffix(b"\r\n").unwrap_or(raw);
    require!(!line.contains(&b'\r'), "bare carriage return in JSONL row");
    let value: V = serde_json::from_slice(line)?;
    let mut normalized = std::borrow::Cow::Borrowed(line);
    let mut stack = Vec::new();
    let mut objects: Vec<Vec<String>> = Vec::new();
    while let Some((&b, rest)) = line.split_first() {
        match b {
            b'{' => {
                stack.push(objects.len());
                objects.push(Vec::new());
            }
            b'}' => {
                stack.pop().ok_or("unexpected object end")?;
            }
            b'"' => {
                let mut token = serde_json::Deserializer::from_slice(line).into_iter::<String>();
                let s = token.next().ok_or("missing string")??;
                line = &line[token.byte_offset()..];
                if line.trim_ascii_start().starts_with(b":") {
                    let index = *stack.last().ok_or("key outside object")?;
                    require!(!objects[index].contains(&s), "duplicate object key: {s}");
                    objects[index].push(s);
                }
                continue;
            }
            b'-' | b'0'..=b'9' => {
                // Strings, including escaped quotes, were consumed as whole
                // tokens above. Only an unquoted, complete -0 loses its sign.
                let mut token =
                    serde_json::Deserializer::from_slice(line).into_iter::<serde_json::Number>();
                let number = token.next().ok_or("missing number")??;
                let (spelling, tail) = line.split_at(token.byte_offset());
                if spelling == b"-0" {
                    let offset = normalized.len() - line.len();
                    normalized.to_mut()[offset] = b' ';
                } else if number.is_f64() {
                    // An integer outside i64/u64 must not round to a float.
                    require!(
                        spelling.iter().any(|b| matches!(b, b'.' | b'e' | b'E')),
                        "integer outside the JSON i64/u64 domain"
                    );
                }
                line = tail;
                continue;
            }
            _ => {}
        }
        line = rest;
    }
    let value = match normalized {
        std::borrow::Cow::Borrowed(_) => value,
        std::borrow::Cow::Owned(bytes) => serde_json::from_slice(&bytes)?,
    };
    require!(value.is_object(), "expected JSONL object");
    Ok((value, objects))
}

// Consume exactly one key list per object, and every field exactly once.
fn emit(v: V, order: &mut impl Iterator<Item = Vec<String>>, out: &mut Vec<u8>) -> R<()> {
    match v {
        V::Object(mut fields) => {
            let keys = order.next().ok_or("missing key order")?;
            require!(keys.len() == fields.len(), "object field count changed");
            out.push(b'{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                serde_json::to_writer(&mut *out, &k)?;
                out.push(b':');
                emit(fields.remove(&k).ok_or("incorrect key order")?, order, out)?;
            }
            out.push(b'}');
        }
        V::Array(items) => {
            out.push(b'[');
            for (i, item) in items.into_iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                emit(item, order, out)?;
            }
            out.push(b']');
        }
        // Compact legacy reports use scientific notation outside [1e-4,
        // 1e16), with a signed exponent of at least two digits. This only
        // affects payloads: a float must never become an integer identity.
        V::Number(n) if n.is_f64() => {
            let f = n.as_f64().ok_or("bad JSON number")?;
            if f != 0.0 && !(1e-4..1e16).contains(&f.abs()) {
                let text = format!("{f:e}");
                let (mantissa, exponent) = text.split_once('e').ok_or("bad exponent")?;
                write!(out, "{mantissa}e{:+03}", exponent.parse::<i32>()?)?;
            } else {
                serde_json::to_writer(out, &n)?;
            }
        }
        _ => serde_json::to_writer(out, &v)?,
    }
    Ok(())
}

pub(super) fn compare(reference: &[u8], current: &[u8], implementation: &V) -> R<V> {
    require!(
        reference.ends_with(b"\n") && current.ends_with(b"\n"),
        "comparison needs complete JSONL rows"
    );
    let mut original = reference.split_inclusive(|b| *b == b'\n');
    let header = original.next().ok_or("missing header")?;
    let expected = &reference[header.len()..];
    for line in original.clone() {
        decode(line)?;
    }
    let mut lines = current.split_inclusive(|b| *b == b'\n');
    let (new, _) = decode(lines.next().ok_or("missing current header")?)?;
    headers(&decode(header)?.0, &new, implementation)?;
    require!(new["seq"] == 0, "row identities are not consecutive");
    let mut removed = BTreeMap::new();
    let mut rows = Vec::new();
    let mut orders = Vec::new();
    for line in lines {
        let (mut row, mut keys) = decode(line)?;
        require!(row["when"].is_u64(), "observation outside u64");
        require!(
            row["seq"] == rows.len() + 1,
            "row identities are not consecutive"
        );
        first_life(&mut row, &mut removed)?;
        // Only top-level scalars and the empty abandoned list can disappear.
        keys[0].retain(|k| row.get(k).is_some());
        orders.push(keys);
        rows.push(row);
    }
    let cut = reservations(&rows, new["nodes"].as_array().ok_or("missing nodes")?)?;
    let mut body = Vec::new();
    let mut kept = 0;
    let current_rows = rows.len() + 1;
    for (mut row, order) in rows.into_iter().zip(orders) {
        if cut.retain(&mut row)? {
            kept += 1;
            row["seq"] = json!(kept);
            let mut keys = order.into_iter();
            emit(row, &mut keys, &mut body)?;
            require!(keys.next().is_none(), "excess key in row");
            body.push(b'\n');
        }
    }
    let skipped = current_rows - 1 - kept;
    require!(
        skipped == 3 * cut.ids.len(),
        "reservation removal was not exact"
    );
    if body != expected {
        let same = body
            .split_inclusive(|b| *b == b'\n')
            .zip(original)
            .take_while(|(a, b)| a == b)
            .count();
        return Err(format!(
            "body differs outside the exact allowlist at original line {}",
            same + 2
        )
        .into());
    }
    Ok(json!({
        "reference_sha256":hex(reference),"current_sha256":hex(current),
        "reference_body_sha256":hex(expected),"projected_body_sha256":hex(&body),
        "reference_rows":kept+1,"current_rows":current_rows,
        "removed_reservation_desire_ids":cut.ids,"removed_reservation_rows":skipped,
        "verified_first_incarnation_fields":removed,
        "headers_verified_separately":true,"exact_body_match":true,
    }))
}

#[cfg(test)]
#[path = "compatibility_tests.rs"]
mod tests;
