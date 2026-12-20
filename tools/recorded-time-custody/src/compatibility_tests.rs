use super::*;

#[path = "compatibility_fixtures.rs"]
mod fixtures;
use fixtures::{COMMIT, PAXOS, SEND};

struct Pair {
    reference: &'static str,
    candidate: &'static str,
}

fn implementation() -> V {
    let mut imp = original();
    imp["dirty"] = json!(true);
    imp["source_sha256"] = json!("f".repeat(64));
    imp
}

fn check(reference: &str, candidate: &str) -> R<V> {
    compare(
        reference.as_bytes(),
        candidate.as_bytes(),
        &implementation(),
    )
}

impl Pair {
    fn report(&self) -> V {
        check(self.reference, self.candidate).unwrap()
    }

    fn refuse(&self, changed: &str, reason: &str) {
        let e = check(self.reference, changed).unwrap_err().to_string();
        assert!(e.contains(reason), "{e}, expected {reason}");
    }

    // Edit a single row without accidentally reserializing the other keys.
    fn change(&self, seq: usize, from: &str, to: &str) -> String {
        let line = self.candidate.lines().nth(seq).unwrap();
        assert!(line.contains(from), "missing {from} in {line}");
        self.candidate.replace(line, &line.replacen(from, to, 1))
    }
}

#[test]
fn only_first_life_fields_are_removed_not_payload_collisions() {
    let r = SEND.report();
    assert_eq!(r["removed_reservation_rows"], 0);
    assert_eq!(r["verified_first_incarnation_fields"]["to_incarnation"], 2);
    assert_eq!(r["projected_body_sha256"], r["reference_body_sha256"]);
    let changed = SEND
        .candidate
        .replace(r#""incarnation":9"#, r#""incarnation":0"#);
    SEND.refuse(
        &changed,
        "body differs outside the exact allowlist at original line 5",
    );
}

#[test]
fn reservation_close_count_and_ancestry_move_together() {
    let r = PAXOS.report();
    assert_eq!(r["removed_reservation_desire_ids"], json!([0]));
    assert_eq!(r["removed_reservation_rows"], 3);
    assert_eq!(r["current_rows"], 15);
    assert_eq!(r["reference_rows"], 12);
    assert_eq!(
        r["projected_body_sha256"],
        "f7576467b74b2f80959b31de46ead8f756c6876e8c8b94946fd2b9a60b357c78"
    );
}

#[test]
fn wrong_reservation_identity_time_shape_or_fulfillment_is_not_erased() {
    for (from, to, why) in [
        (r#""node":0"#, r#""node":0.0"#, "initial ballot"),
        (
            r#""parent_input_id":0"#,
            r#""parent_input_id":0.0"#,
            "not an integer",
        ),
        (r#""desire_id":0"#, r#""desire_id":0.0"#, "not an integer"),
        (r#""when":1"#, r#""when":2"#, "first-Tick boundary"),
        (
            r#""reason":null"#,
            r#""reason":null,"extra":"not allowlisted""#,
            "unapproved fields",
        ),
        ("fulfilled", "refused", "not fulfilled"),
        (
            r#""reason":null"#,
            r#""reason":"uncertain""#,
            "not fulfilled",
        ),
    ] {
        PAXOS.refuse(&PAXOS.change(8, from, to), why);
    }
    let mut rows = PAXOS.candidate.lines().collect::<Vec<_>>();
    rows.remove(8);
    let mut missing = String::new();
    for (i, row) in rows.into_iter().enumerate() {
        let (_, tail) = row.split_once(',').unwrap();
        missing.push_str(&format!("{{\"seq\":{i},{tail}\n"));
    }
    PAXOS.refuse(&missing, "complete desire/attempt/result");
}

#[test]
fn only_first_claim_is_allowed() {
    assert_eq!(
        COMMIT.report()["verified_first_incarnation_fields"]["commit_result.classification"],
        1
    );
    for why in ["relearning", "duplicate", "conflict"] {
        COMMIT.refuse(&COMMIT.change(7, "first_claim", why), "not a first claim");
    }
}

#[test]
fn first_incarnation_is_integer_zero() {
    for bad in ["1", "0.0", "false"] {
        SEND.refuse(
            &SEND.change(1, r#""incarnation":0"#, &format!("\"incarnation\":{bad}")),
            "nontrivial incarnation",
        );
    }
}

#[test]
fn header_build_configuration_and_extra_fields_are_checked() {
    let mut stale: V = serde_json::from_str(SEND.candidate.lines().next().unwrap()).unwrap();
    stale["implementation"] = original();
    SEND.refuse(
        &SEND.change(
            0,
            SEND.candidate.lines().next().unwrap(),
            &stale.to_string(),
        ),
        "current build sources",
    );
    for (from, to, why) in [
        (
            r#""seed":42"#,
            r#""seed":43"#,
            "header changed outside allowlist: seed",
        ),
        (r#""count":1"#, r#""count":2"#, "configuration changed"),
        (
            r#""seed":42"#,
            r#""seed":42,"extra":"not metadata""#,
            "header field set changed",
        ),
    ] {
        SEND.refuse(&SEND.change(0, from, to), why);
    }
}

#[test]
fn extra_body_fields_and_noninteger_references_are_not_repaired() {
    let id = r#""desire_id":0"#;
    SEND.refuse(
        &SEND.change(6, id, r#""desire_id":0,"extra":1"#),
        "body differs",
    );
    SEND.refuse(
        &SEND.change(6, id, r#""desire_id":0.0"#),
        "desire_id is not an integer",
    );
    PAXOS.refuse(
        &PAXOS.change(6, r#""count":2"#, r#""count":3"#),
        "close count",
    );
}

#[test]
fn neither_world_nor_payload_keys_can_be_sorted_to_fit() {
    for (from, to) in [
        (r#""seq":4,"when":1"#, r#""when":1,"seq":4"#),
        (
            r#""incarnation":9,"desire_id":17"#,
            r#""desire_id":17,"incarnation":9"#,
        ),
    ] {
        SEND.refuse(
            &SEND.change(4, from, to),
            "body differs outside the exact allowlist at original line 5",
        );
    }
}

#[test]
fn escaped_keys_and_punctuation_in_a_payload_are_data() {
    let text = r#""text":"λ""#;
    let tricky = r#""t\"}":{"z":[{"b":"} \":","a":0}],"a":"λ"}"#;
    let old = SEND.reference.replace(text, tricky);
    let new = SEND.candidate.replace(text, tricky);
    assert!(old.contains(tricky));
    check(&old, &new.replace("λ", r#"\u03bb"#)).unwrap();
}

#[test]
fn pending_references_follow_the_same_cut_as_envelopes() {
    let old = format!(
        "{}{}\n",
        PAXOS.reference,
        r#"{"seq":12,"when":2,"who":"bench","what":"finalize","why":"scenario","account":{"open_attempts":[0],"unreached_desires":[0]}}"#
    );
    let new = format!(
        "{}{}\n",
        PAXOS.candidate,
        r#"{"seq":15,"when":2,"who":"bench","what":"finalize","why":"scenario","account":{"open_attempts":[1],"unreached_desires":[1]}}"#
    );
    check(&old, &new).unwrap();
    for (bad, reason) in [("0", "absent or removed desire"), ("1.0", "not an integer")] {
        let changed = new.replace("[1]", &format!("[{bad}]"));
        let err = check(&old, &changed).unwrap_err().to_string();
        assert!(err.contains(reason), "{err}");
    }
    let dangling = PAXOS.change(12, r#""parent_desire_id":1"#, r#""parent_desire_id":0"#);
    PAXOS.refuse(&dangling, "absent or removed desire");
}

#[test]
fn negative_zero_is_integer_only_when_spelled_as_an_integer() {
    let key = r#""incarnation":0"#;
    let current = SEND.change(1, key, r#""incarnation":-0"#);
    let r = check(SEND.reference, &current).unwrap();
    assert_ne!(r["current_sha256"], SEND.report()["current_sha256"]);
    assert_eq!(
        r["projected_body_sha256"],
        SEND.report()["projected_body_sha256"]
    );

    let retained = SEND.change(4, r#""desire_id":0"#, r#""desire_id":-0"#);
    check(SEND.reference, &retained).unwrap();
    for bad in ["-0.0", "0.0", "-0e0", "0E+1", "false"] {
        SEND.refuse(
            &SEND.change(1, key, &format!("\"incarnation\":{bad}")),
            "nontrivial incarnation",
        );
    }
    let (data, _) = decode(br#"{"-0":"-0","list":[-0,-0.0,-0.1,-10]}"#).unwrap();
    assert_eq!(data, json!({"-0":"-0","list":[0,-0.0,-0.1,-10]}));
    assert!(decode(br#"{"a":-00}"#).is_err());
}

#[test]
fn duplicates_are_ambiguous_even_in_erased_fields_or_identical_payloads() {
    for (seq, from, to) in [
        (0, r#""seed":42"#, r#""seed":42,"seed":42"#),
        (
            1,
            r#""incarnation":0"#,
            r#""incarnation":7,"\u0069ncarnation":0"#,
        ),
        (4, r#""text":"λ""#, r#""text":"wrong","text":"λ""#),
    ] {
        SEND.refuse(&SEND.change(seq, from, to), "duplicate object key");
    }
    PAXOS.refuse(
        &PAXOS.change(
            8,
            r#""outcome":"fulfilled""#,
            r#""outcome":"refused","outcome":"fulfilled""#,
        ),
        "duplicate object key",
    );
    let ambiguous = SEND
        .reference
        .replacen(r#""seed":42"#, r#""seed":43,"seed":42"#, 1);
    assert!(
        check(&ambiguous, SEND.candidate)
            .unwrap_err()
            .to_string()
            .contains("duplicate object key")
    );
}

#[test]
fn out_of_domain_integers_do_not_become_floats() {
    let (v, _) = decode(br#"{"min":-9223372036854775808,"max":18446744073709551615}"#).unwrap();
    assert_eq!(v["min"], i64::MIN);
    assert_eq!(v["max"], u64::MAX);
    for bad in ["18446744073709551616", "-9223372036854775809"] {
        let new = SEND.change(6, r#""desire_id":0"#, &format!("\"desire_id\":{bad}"));
        SEND.refuse(&new, "integer outside");
    }
    let outside = |s: &str| s.replacen(r#""node":0"#, r#""node":2147483648"#, 1);
    assert!(
        check(&outside(SEND.reference), &outside(SEND.candidate))
            .unwrap_err()
            .to_string()
            .contains("node outside i32")
    );
}

#[test]
fn line_endings_are_not_whitespace_between_tokens() {
    check(SEND.reference, &SEND.candidate.replace('\n', "\r\n")).unwrap();
    for seq in [0, 3] {
        SEND.refuse(&SEND.change(seq, ",", ",\r"), "bare carriage return");
    }
}

#[test]
fn a_drop_carries_only_the_sending_life() {
    let drop = r#"{"seq":12,"when":2,"who":"bench","what":"drop","why":"message","message_id":0,"from":0,"to":0}"#;
    let reference = format!("{}{drop}\n", SEND.reference);
    let dropped = |suffix: &str| {
        format!(
            "{}{}\n",
            SEND.candidate,
            drop.replace(r#""to":0"#, &format!("\"to\":0{suffix}"))
        )
    };
    let report = check(&reference, &dropped(r#","from_incarnation":0"#)).unwrap();
    assert_eq!(
        report["verified_first_incarnation_fields"]["from_incarnation"],
        5
    );
    for (suffix, reason) in [
        ("", "missing required field 'from_incarnation'"),
        (r#","from_incarnation":1"#, "nontrivial from_incarnation"),
        (
            r#","from_incarnation":0,"to_incarnation":0"#,
            "body differs",
        ),
    ] {
        let err = check(&reference, &dropped(suffix)).unwrap_err().to_string();
        assert!(err.contains(reason), "{err}");
    }
}

#[test]
fn sorting_a_prepare_would_hide_a_changed_wire_order() {
    let sorted = r#"{"ballot":[1,0],"from_slot":0,"type":"prepare"}"#;
    let changed = r#"{"type":"prepare","ballot":[1,0],"from_slot":0}"#;
    let old = PAXOS.reference.replace(changed, sorted);
    let current = PAXOS.candidate.replace(changed, sorted);
    check(&old, &current).unwrap();
    let err = check(&old, &current.replacen(sorted, changed, 1))
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("body differs outside the exact allowlist at original line 5"),
        "{err}"
    );
}

#[test]
fn numeric_payloads_use_the_reference_writers_exponent_spelling() {
    let (value, order) = decode(br#"{"examples":[-0.0,1e2,1e-4,0.00001,-1e-7,1e16]}"#).unwrap();
    let mut out = Vec::new();
    emit(value, &mut order.into_iter(), &mut out).unwrap();
    assert_eq!(
        out,
        br#"{"examples":[-0.0,100.0,0.0001,1e-05,-1e-07,1e+16]}"#
    );
}
