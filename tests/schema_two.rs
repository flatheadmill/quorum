//! The legacy host is still an executable contract, not just a readable grammar.
//! The fixture hashes the complete stdout of `quorum <name>` at clean c24efe4.
//! Do not regenerate it from the implementation being tested.

use quorum::tape::{Event, Implementation, hash};
use serde_json::Value;
use std::process::Command;

#[test]
fn accepted_schema_two_captures_change_only_the_build_identity() {
    let baseline: Value = serde_json::from_str(include_str!("fixtures/schema_two.json")).unwrap();
    let captures = baseline["captures"].as_object().unwrap();
    assert_eq!(captures.len(), 48);
    let current = serde_json::to_value(Implementation::current()).unwrap();
    for (name, expected) in captures {
        let output = Command::new(env!("CARGO_BIN_EXE_quorum"))
            .arg(name)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let bytes = output.stdout;
        let end = bytes.iter().position(|b| *b == b'\n').unwrap();
        let mut header: Event = serde_json::from_slice(&bytes[..end]).unwrap();
        assert_eq!(header.fields["schema"], 2, "{name}");
        assert_eq!(header.fields["implementation"], current, "{name}");
        assert_eq!(serde_json::to_vec(&header).unwrap(), bytes[..end], "{name}");

        // Rewrite just the header implementation, never user data or event rows.
        header.fields["implementation"] = baseline["implementation"].clone();
        let mut normalized = serde_json::to_vec(&header).unwrap();
        normalized.extend_from_slice(&bytes[end..]);
        assert_eq!(hash(&normalized), expected.as_str().unwrap(), "{name}");
    }
}
