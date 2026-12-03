#!/usr/bin/env python3
"""The commissioned, fail-closed no-crash tape comparison; not a tape repairer."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import subprocess
import tomllib

CONTRACT = "replacement-without-borrowed-memory/1"
ORACLE_MANIFEST = "c1e1a171510eb3b3fa766236b71c5f236219226e2d52716435f2484e9ecbe85e"
OLD_IMPLEMENTATION = {
    "crate_name": "quorum",
    "dirty": False,
    "revision": "a181ae71b12ded560a47cb5f880b9888e04a2e6a",
    "source_sha256": "931be38d0f071cfa2ac22fd1aef6556855d6ff54b309c3a5153f621dabf7ffdc",
    "version": "0.1.0",
}
HEADER_FIELDS = {
    "seq", "when", "who", "what", "why", "acceptors", "clock", "implementation",
    "nodes", "scenario", "schema", "seed", "world",
}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def current_implementation(root):
    """Match build.rs; Git is read only for build provenance, never a diff check."""
    root = Path(root)
    paths = [Path("Cargo.toml"), Path("Cargo.lock"), Path("build.rs")]
    paths += [path.relative_to(root) for path in (root / "src").rglob("*") if path.is_file()]
    source = hashlib.sha256()
    for relative in sorted(paths):
        path = root / relative
        assert not path.is_symlink(), f"source symlink: {relative}"
        data = path.read_bytes()
        source.update(str(relative).encode())
        source.update(b"\0")
        source.update(len(data).to_bytes(8, "little"))
        source.update(data)
    git = lambda *args: subprocess.check_output(["git", "-C", str(root), *args], text=True)
    package = tomllib.loads((root / "Cargo.toml").read_text())["package"]
    return {
        "crate_name": package["name"], "version": package["version"],
        "revision": git("rev-parse", "HEAD").strip(),
        "dirty": bool(git("status", "--porcelain", "--untracked-files=all", "--", "src", "Cargo.toml", "Cargo.lock", "build.rs")),
        "source_sha256": source.hexdigest(),
    }


def oracle_input(root, relative):
    root = Path(root).resolve(strict=True)
    manifest = (root / "SHA256SUMS").read_bytes()
    assert digest(manifest) == ORACLE_MANIFEST, "sealed compatibility manifest changed"
    records = dict(line.split("  ", 1)[::-1] for line in manifest.decode().splitlines())
    assert len(records) == 1049, "sealed payload inventory changed"
    relative = Path(relative)
    assert not relative.is_absolute() and ".." not in relative.parts, "reference must be a bundle-relative path"
    path = root / relative
    assert not path.is_symlink() and path.resolve(strict=True).is_relative_to(root), "reference escaped sealed bundle"
    data = path.read_bytes()
    assert digest(data) == records[str(relative)], f"sealed reference changed: {relative}"
    return data


def headers(old, new, implementation):
    assert set(old) == set(new) == HEADER_FIELDS, "header field set changed"
    assert old["schema"] == 1 and type(old["schema"]) is int, "reference is not accepted schema one"
    assert new["schema"] == 2 and type(new["schema"]) is int, "replacement capture is not schema two"
    assert canonical(old["implementation"]) == canonical(OLD_IMPLEMENTATION), "reference build identity changed"
    assert canonical(new["implementation"]) == canonical(implementation), "capture does not identify current build sources"
    for key in HEADER_FIELDS - {"schema", "implementation", "nodes"}:
        assert canonical(old[key]) == canonical(new[key]), f"header changed outside allowlist: {key}"
    assert len(old["nodes"]) == len(new["nodes"]), "node membership changed"
    for before, after in zip(old["nodes"], new["nodes"]):
        assert set(before) == set(after) == {"node", "algorithm", "config"}, "node declaration fields changed"
        assert canonical(before["node"]) == canonical(after["node"]), "node identity changed"
        assert before["algorithm"] == after["algorithm"], "algorithm changed"
        expected = dict(before["config"])
        if before["algorithm"] == "multi-paxos":
            assert "contract" not in expected, "old declaration unexpectedly has a replacement contract"
            expected["contract"] = CONTRACT
        assert canonical(after["config"]) == canonical(expected), "configuration changed outside contract declaration"


def first_incarnation_fields(row, removed):
    what, why = row["what"], row["why"]
    assert what not in {"arm_crash", "crash", "recover"}, "no-crash comparison received lifecycle changes"

    def zero(field):
        value = row.pop(field)
        assert type(value) is int and value == 0, f"nontrivial {field} on {what}/{why}"
        removed[field] += 1

    if what in {"spawn", "dispatch", "desire", "close", "attempt", "result"}:
        zero("incarnation")
    if (what in {"attempt", "result"} and why == "send") or (what in {"arrive", "dispatch", "drop"} and why == "message"):
        zero("from_incarnation")
    if what in {"arrive", "dispatch"} and why == "message":
        zero("to_incarnation")
    if what == "spawn":
        assert row.pop("input_id") is None, "spawn names an active input"
        assert row.pop("abandoned_desires") == [], "spawn abandons desires"
        removed["spawn.input_id"] += 1
        removed["spawn.abandoned_desires"] += 1
    if what == "result" and why == "commit":
        assert row.pop("classification") == "first_claim", "no-crash claim is not a first claim"
        removed["commit_result.classification"] += 1
    if what == "finalize":
        assert "crash_arm" not in row["account"], "pending arm cannot be normalized away"


def reservations(rows, nodes):
    """Recognize exactly one fulfilled first-Tick reservation per active proposer."""
    first_ticks = {}
    desires = {}
    input_desires = Counter()
    closes = {}
    candidates = {}
    tick_times = {}
    for index, row in enumerate(rows):
        what, why = row["what"], row["why"]
        if what == "dispatch" and why == "tick":
            first_ticks.setdefault(row["to"], row["input_id"])
            tick_times.setdefault(row["to"], row["when"])
        if what == "desire":
            identity = row["desire_id"]
            assert type(identity) is int and identity == len(desires), "desire identities are not consecutive"
            desires[identity] = row
            input_desires[(row["node"], row["parent_input_id"])] += 1
        if what == "close":
            key = (row["node"], row["input_id"])
            assert row["count"] == input_desires[key], "close count does not describe the whole answer"
            closes[key] = row
        if what in {"desire", "attempt", "result"} and why == "save" and isinstance(row["record"], dict) and row["record"].get("record") == "campaign_reserved":
            record = row["record"]
            node = nodes[row["node"]]
            config = node["config"]
            assert node["algorithm"] == "multi-paxos" and config["contract"] == CONTRACT, "reservation is outside the declared contract"
            assert type(config["active_proposer"]) is int and config["active_proposer"] == row["node"] and row["node"] in config["proposers"], "inactive proposer reserved a campaign"
            assert set(record) == {"record", "ballot"}, "reservation grammar changed"
            assert canonical(record["ballot"]) == canonical([config["initial_round"], row["node"]]), "reservation is not the declared initial ballot"
            assert first_ticks.get(row["node"]) == row["parent_input_id"], "reservation is not owned by the first Tick"
            if what == "desire":
                assert input_desires[(row["node"], row["parent_input_id"])] == 1, "reservation was not the first desire"
            base_fields = {"seq", "when", "who", "what", "why", "node", "parent_input_id", "desire_id", "record"}
            assert set(row) == base_fields | ({"outcome", "reason"} if what == "result" else set()), "reservation row has unapproved fields"
            assert all(type(row[field]) is int for field in ("node", "parent_input_id", "desire_id", "when")), "reservation identity or time is not an integer"
            assert row["who"] == (f'node:{row["node"]}' if what == "desire" else "bench"), "reservation actor changed"
            assert row["when"] == tick_times[row["node"]], "reservation crossed its first-Tick boundary"
            if what == "result":
                assert row["outcome"] == "fulfilled" and row["reason"] is None, "reservation was not fulfilled"
            candidates.setdefault(row["desire_id"], []).append((index, row))
    removed_counts = Counter()
    owners = set()
    for identity, occurrences in candidates.items():
        assert [row["what"] for _, row in occurrences] == ["desire", "attempt", "result"], "reservation is not a complete desire/attempt/result triple"
        first = occurrences[0][1]
        node, input_id = first["node"], first["parent_input_id"]
        assert node not in owners, "more than one reservation for an uncrashed proposer"
        owners.add(node)
        for _, row in occurrences:
            assert row["node"] == node and row["parent_input_id"] == input_id and row["record"] == first["record"], "reservation ancestry changed"
        assert (node, input_id) in closes, "reservation answer did not close"
        removed_counts[(node, input_id)] += 1
    active = {node for node, spec in nodes.items() if spec["algorithm"] == "multi-paxos" and spec["config"]["active_proposer"] == node and node in first_ticks}
    assert owners == active, "missing or excess first-Tick reservations"
    return set(candidates), removed_counts, desires


def compare(reference, current, implementation):
    assert reference.endswith(b"\n") and current.endswith(b"\n"), "comparison needs complete JSONL rows"
    original = reference.splitlines(keepends=True)
    old = [json.loads(line) for line in original]
    new = [json.loads(line) for line in current.splitlines()]
    headers(old[0], new[0], implementation)
    removed_fields = Counter()
    for index, row in enumerate(new):
        assert type(row["seq"]) is int and row["seq"] == index, "row identities are not consecutive"
        if index:
            first_incarnation_fields(row, removed_fields)
    nodes = {node["node"]: node for node in new[0]["nodes"]}
    removed_ids, removed_counts, desires = reservations(new[1:], nodes)
    remap = {identity: index for index, identity in enumerate(identity for identity in desires if identity not in removed_ids)}
    body = []
    removed_rows = 0
    for row in new[1:]:
        for field in ("desire_id", "parent_desire_id"):
            if field in row:
                assert type(row[field]) is int, f"{field} is not an integer"
        if row["what"] in {"desire", "attempt", "result"} and row["desire_id"] in removed_ids:
            removed_rows += 1
            continue
        if row["what"] == "close":
            row["count"] -= removed_counts[(row["node"], row["input_id"])]
        if "desire_id" in row:
            row["desire_id"] = remap[row["desire_id"]]
        if "parent_desire_id" in row:
            row["parent_desire_id"] = remap[row["parent_desire_id"]]
        if row["what"] == "finalize":
            for key in ("unreached_desires", "open_attempts"):
                assert all(type(identity) is int for identity in row["account"][key]), "pending desire identity is not an integer"
                row["account"][key] = [remap[identity] for identity in row["account"][key]]
        row["seq"] = len(body) + 1
        body.append(row)
    assert removed_rows == 3 * len(removed_ids), "reservation removal was not exact"
    normalized = b"".join((json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode() for row in body)
    expected = b"".join(original[1:])
    if normalized != expected:
        actual_lines, expected_lines = normalized.splitlines(), expected.splitlines()
        first = next((index for index, pair in enumerate(zip(actual_lines, expected_lines), 2) if pair[0] != pair[1]), min(len(actual_lines), len(expected_lines)) + 2)
        raise AssertionError(f"body differs outside the exact allowlist at original line {first}")
    return {
        "reference_sha256": digest(reference), "current_sha256": digest(current),
        "reference_body_sha256": digest(expected), "projected_body_sha256": digest(normalized),
        "reference_rows": len(old), "current_rows": len(new),
        "removed_reservation_desire_ids": sorted(removed_ids),
        "removed_reservation_rows": removed_rows,
        "verified_first_incarnation_fields": dict(sorted(removed_fields.items())),
        "headers_verified_separately": True, "exact_body_match": True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("oracle", type=Path)
    parser.add_argument("reference", help="path relative to the sealed oracle")
    parser.add_argument("current", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    report = compare(oracle_input(args.oracle, args.reference), args.current.read_bytes(), current_implementation(root))
    print(json.dumps(report, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
