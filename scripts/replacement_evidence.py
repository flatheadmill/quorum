#!/usr/bin/env python3
"""Retain native replacement evidence and compare immutable historical testimony."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess

from replacement_compatibility import compare, current_implementation, digest, ORACLE_MANIFEST
from replacement_legacy_reports import regenerate

REPO = Path(__file__).resolve().parents[1]
OUTPUT = REPO / "target/replacement-evidence"
BINARY = REPO / "target/debug/quorum"
COMMISSION = "89df22ed837dc34b3f7fc3bba55d4b2afaaafaa29f16b673f04c17031d9a899c"


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n")


def source_manifest():
    paths = [REPO / name for name in ("Cargo.toml", "Cargo.lock", "build.rs")]
    for directory in ("src", "tests", "scripts", "docs"):
        paths.extend(path for path in (REPO / directory).rglob("*")
                     if path.is_file() and "__pycache__" not in path.parts)
    return "".join(f"{digest(path.read_bytes())}  {path.relative_to(REPO)}\n"
                   for path in sorted(paths))


def validate_paths(oracle, probes):
    output = OUTPUT.resolve()
    assert not OUTPUT.is_symlink(), "evidence output must not be a symlink"
    for source in (oracle, probes):
        if source is not None:
            source = source.resolve(strict=True)
            assert not source.is_relative_to(output) and not output.is_relative_to(source), "input/output overlap"
    assert digest((oracle / "SHA256SUMS").read_bytes()) == ORACLE_MANIFEST


class Commands:
    def __init__(self):
        self.records = []

    def run(self, arguments, destination, success=True):
        command = [str(BINARY), *map(str, arguments)]
        result = subprocess.run(command, capture_output=True, check=False)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(result.stdout)
        stderr = destination.with_name(destination.name + ".stderr.txt")
        stderr.write_bytes(result.stderr)
        self.records.append({"argv": command, "returncode": result.returncode,
                             "stdout": str(destination.relative_to(OUTPUT)),
                             "stderr": str(stderr.relative_to(OUTPUT))})
        save(OUTPUT / "commands.json", self.records)
        assert (result.returncode == 0) == success, (command, result.returncode, result.stderr.decode())
        print(f"{arguments[0]} {arguments[1] if len(arguments) > 1 else ''}: exit {result.returncode}; {destination.relative_to(OUTPUT)}")
        return result


def check_tape(commands, path, expectation=None):
    data = path.read_bytes()
    rows = [json.loads(line) for line in data.splitlines()]
    expected = expectation or {"judgments": {"honest_replay": "passes"}}
    if "source_sha256" in expected:
        assert expected["source_sha256"] == digest(data)
    judgments = expected["judgments"]
    base = path.with_suffix("")
    inspection = json.loads(commands.run(["inspect", path], Path(str(base) + ".inspect.json")).stdout)
    prefixes = json.loads(commands.run(["prefixes", path], Path(str(base) + ".prefixes.json")).stdout)
    assert inspection["source_sha256"] == prefixes["source_sha256"] == digest(data)
    assert prefixes["prefixes"] == len(rows) + 1
    replay_ok = judgments["honest_replay"] == "passes"
    replay = commands.run(["replay", path], Path(str(base) + ".replay.json"), replay_ok)
    if not replay_ok:
        error = expected.get("expected_error", judgments.get("replay_error"))
        assert error and replay.stderr.decode().strip() == error
    algorithms = {spec["algorithm"] for spec in rows[0]["nodes"]}
    if algorithms == {"raft"}:
        commands.run(["vote", path], Path(str(base) + ".vote.json"), judgments.get("vote", "established") != "violates")
    elif algorithms == {"multi-paxos"}:
        report = json.loads(commands.run(["paxos-account", path, "--json"], Path(str(base) + ".account.json")).stdout)
        commands.run(["paxos-account", path], Path(str(base) + ".account.txt"))
        assert report["world"]["error"] is None
        assert report["account_version"] == "multi-paxos-account/2"
        violated = [item for item in report["obligations"] if item["verdict"] == "violated"]
        assert bool(violated) == (judgments.get("account", "established") == "violates"), violated
    return {"path": str(path.relative_to(OUTPUT)), "source_sha256": digest(data),
            "rows": len(rows), "prefixes": prefixes["prefixes"], "judgments": judgments}


def external_probes(bundle, implementation):
    if bundle is None:
        result = {"status": "incomplete", "reason": "Quorum/buddy-owned external probes not supplied",
                  "required_protocols": ["raft", "multi-paxos"], "probes": []}
        save(OUTPUT / "external-probes.json", result)
        return result
    manifest_bytes = (bundle / "probes.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    assert manifest["implementation"] == implementation, "external probes target another candidate"
    probes = manifest["probes"]
    assert len(probes) == 2 and {probe["protocol"] for probe in probes} == {"raft", "multi-paxos"}
    destination = OUTPUT / "external-probes"
    destination.mkdir(parents=True)
    (destination / "probes.json").write_bytes(manifest_bytes)
    results = []
    for probe in probes:
        assert probe["prediction"].strip() and probe["causal_account"].strip()
        directory = destination / probe["protocol"]
        directory.mkdir()
        for relative, expected_hash in probe["sources"].items():
            relative_path = Path(relative)
            assert not relative_path.is_absolute() and ".." not in relative_path.parts
            source = bundle / relative_path
            assert not source.is_symlink() and source.resolve(strict=True).is_relative_to(bundle)
            data = source.read_bytes()
            assert digest(data) == expected_hash, f"external probe source changed: {relative}"
            target = directory / relative_path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        receipt_path = bundle / probe["independent_receipt"]
        receipt_bytes = receipt_path.read_bytes()
        assert digest(receipt_bytes) == probe["independent_receipt_sha256"]
        receipt = json.loads(receipt_bytes)
        assert receipt["implementation"] == implementation and receipt["sources"] == probe["sources"]
        assert receipt["prediction"] == probe["prediction"] and receipt["matches_prediction"] is True
        (directory / "independent-receipt.json").write_bytes(receipt_bytes)
        command = probe["argv"]
        assert isinstance(command, list) and command and all(isinstance(arg, str) for arg in command)
        environment = os.environ.copy()
        environment.update(QUORUM_REPO=str(REPO), QUORUM_BINARY=str(BINARY),
                           QUORUM_EVIDENCE_DIR=str(directory), PYTHONDONTWRITEBYTECODE="1")
        process = subprocess.run(command, cwd=directory, env=environment, capture_output=True,
                                 timeout=60, check=False)
        (directory / "stdout.txt").write_bytes(process.stdout)
        (directory / "stderr.txt").write_bytes(process.stderr)
        assert process.returncode == receipt["returncode"] == 0
        assert digest(process.stdout) == receipt["stdout_sha256"], "external probe did not reproduce the independent result"
        results.append({"protocol": probe["protocol"], "prediction": probe["prediction"],
                        "argv": command, "returncode": process.returncode,
                        "stdout_sha256": digest(process.stdout), "reproduced": True})
    result = {"status": "reproduced", "acceptance": "requires Quorum/buddy judgment", "probes": results}
    save(OUTPUT / "external-probes.json", result)
    return result


def run(oracle, probes):
    implementation = current_implementation(REPO)
    manifest = source_manifest()
    (OUTPUT / "source-manifest.sha256").write_text(manifest)
    print("Implementation:", json.dumps(implementation, sort_keys=True))
    legacy = regenerate(oracle, OUTPUT / "legacy", BINARY)
    inventory = json.loads((oracle / "snapshot-inventory.json").read_bytes())
    assert inventory["replacement_commission_sha256"] == COMMISSION
    shutil.copyfile(oracle / "provenance/replacement-commission.md", OUTPUT / "replacement-commission.md")
    commands = Commands()
    names = commands.run(["scenarios"], OUTPUT / "scenario-names.txt").stdout.decode().splitlines()
    assert len(names) == len(set(names))
    captures = {}
    evidence = []
    for name in names:
        path = OUTPUT / "captures" / f"{name}.a.jsonl"
        other = path.with_name(f"{name}.b.jsonl")
        path.parent.mkdir(parents=True, exist_ok=True)
        commands.run(["capture", name, path], path.with_suffix(".capture.json"))
        commands.run(["capture", name, other], other.with_suffix(".capture.json"))
        assert path.read_bytes() == other.read_bytes(), f"nondeterministic capture: {name}"
        captures[name] = path
        evidence.append(check_tape(commands, path))
    comparisons = []
    references = {"raft": "target/slice2-evidence/raft.a.jsonl",
                  "ping-pong": "target/slice2-evidence/ping-pong.a.jsonl",
                  "calm": "target/calm-evidence/calm.a.jsonl",
                  "duel-inclusion": "target/duel-evidence/duel-inclusion.a.jsonl",
                  "duel-exclusion": "target/duel-evidence/duel-exclusion.a.jsonl"}
    for name, reference in references.items():
        result = compare((oracle / reference).read_bytes(), captures[name].read_bytes(), implementation)
        comparisons.append({"scenario": name, "reference": reference, **result})
    control = REPO / "target/duel-evidence/declared-faulty-answer-to-first-choice.jsonl"
    control_copy = OUTPUT / "declared-duel-control.jsonl"
    shutil.copyfile(control, control_copy)
    comparisons.append({"scenario": "declared-faulty-answer-control", **compare(
        (oracle / "target/duel-evidence/declared-faulty-answer-to-first-choice.jsonl").read_bytes(),
        control_copy.read_bytes(), implementation)})
    save(OUTPUT / "compatibility.json", comparisons)
    for directory in ("raft-sweep", "paxos-sweep", "raft-controls", "paxos-controls"):
        paths = sorted((OUTPUT / directory).glob("*.jsonl"))
        assert paths, f"test evidence missing: {directory}"
        for path in paths:
            expected = json.loads(path.with_suffix(".expect.json").read_bytes())
            evidence.append(check_tape(commands, path, expected))
    external = external_probes(probes, implementation)
    assert source_manifest() == manifest, "source changed while evidence ran"
    result = {"baseline": "complete", "acceptance": "incomplete" if external["status"] == "incomplete" else "awaiting external judgment",
              "implementation": implementation, "commission_sha256": COMMISSION,
              "oracle_manifest_sha256": ORACLE_MANIFEST,
              "source_manifest_sha256": digest(manifest.encode()), "scenarios": names,
              "legacy_complete_reports_equal": legacy["complete_reports_equal"],
              "native_compatibility_comparisons": comparisons,
              "tapes": evidence, "external_probes": external}
    save(OUTPUT / "manifest.json", result)
    print(f"Baseline complete: {len(names)} deterministic scenarios, {len(evidence)} validated tapes, 450 exact legacy reports.")
    print(f"External adversarial evidence: {external['status']}. Acceptance remains Quorum/buddy-owned.")


def seal():
    paths = sorted(path for path in OUTPUT.rglob("*") if path.is_file() and path.name != "SHA256SUMS")
    (OUTPUT / "SHA256SUMS").write_text("".join(f"{digest(path.read_bytes())}  {path.relative_to(OUTPUT)}\n" for path in paths))
    print(f"Evidence: {OUTPUT}; {len(paths)} files; SHA256SUMS {digest((OUTPUT / 'SHA256SUMS').read_bytes())}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("preflight", "run", "seal"))
    parser.add_argument("oracle", type=Path, nargs="?")
    parser.add_argument("probes", type=Path, nargs="?")
    args = parser.parse_args()
    if args.mode == "seal":
        seal()
        return
    assert args.oracle is not None
    oracle = args.oracle.resolve(strict=True)
    probes = args.probes.resolve(strict=True) if args.probes else None
    validate_paths(oracle, probes)
    if args.mode == "run":
        run(oracle, probes)
    else:
        print(f"Read-only oracle: {oracle}; replaceable output: {OUTPUT}")


if __name__ == "__main__":
    main()
