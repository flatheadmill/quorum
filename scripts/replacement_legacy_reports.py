#!/usr/bin/env python3
"""Regenerate complete reports from the sealed, unmodified historical inputs."""
import argparse
import json
from pathlib import Path
import subprocess

from replacement_compatibility import ORACLE_MANIFEST, digest


def verified_inventory(root):
    root = Path(root).resolve(strict=True)
    manifest = (root / "SHA256SUMS").read_bytes()
    assert digest(manifest) == ORACLE_MANIFEST, "unrecognized compatibility oracle"
    entries = {}
    for line in manifest.decode().splitlines():
        expected, relative = line.split("  ", 1)
        path = root / relative
        assert not Path(relative).is_absolute() and ".." not in Path(relative).parts
        assert relative not in entries and not path.is_symlink()
        assert path.resolve(strict=True).is_relative_to(root)
        assert digest(path.read_bytes()) == expected, f"oracle changed: {relative}"
        entries[relative] = expected
    actual = {str(path.relative_to(root)) for path in root.rglob("*") if path.is_file()}
    assert actual == set(entries) | {"SHA256SUMS"}, "oracle file closure changed"
    assert len(entries) == 1049
    inventory = json.loads((root / "snapshot-inventory.json").read_bytes())
    assert len(inventory["account_cases"]) == 218 and len(inventory["duel_cases"]) == 7
    return root, inventory, entries


def regenerate(oracle, output, binary):
    root, inventory, entries = verified_inventory(oracle)
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    comparisons = []
    for group in ("account_cases", "duel_cases"):
        for index, case in enumerate(inventory[group]):
            directory = output / group / f"{index:03d}"
            directory.mkdir(parents=True, exist_ok=True)
            source = root / case["input"]
            data = source.read_bytes()
            assert digest(data) == case["sha256"]["input"]
            (directory / "input.jsonl").write_bytes(data)
            result = {"group": group, "id": case["id"], "input": case["input"],
                      "source_sha256": digest(data), "reports": {}}
            for kind, name, flags in (("json_report", "report.json", ["--json"]),
                                      ("human_report", "human.txt", [])):
                command = [str(binary), "paxos-account", str(source), *flags]
                process = subprocess.run(command, capture_output=True, check=False)
                (directory / name).write_bytes(process.stdout)
                assert process.returncode == 0 and not process.stderr, (command, process.stderr)
                expected = (root / case[kind]).read_bytes()
                assert digest(expected) == case["sha256"][kind]
                assert process.stdout == expected, f"complete legacy report changed: {case['id']} {kind}"
                result["reports"][kind] = {
                    "path": str((directory / name).relative_to(output)),
                    "sha256": digest(process.stdout), "byte_identical": True,
                    "argv": command, "returncode": process.returncode,
                }
            comparisons.append(result)
    judgments = {}
    for name, expected in inventory["accepted_judgment_hashes"].items():
        matches = [relative for relative, value in entries.items()
                   if Path(relative).name == name and value == expected]
        assert matches, f"missing accepted judgment: {name}"
        judgments[name] = {"sha256": expected, "retained_paths": matches,
                           "status": "immutable accepted judgment revalidated"}
    result = {
        "oracle_manifest_sha256": ORACLE_MANIFEST,
        "inventory_sha256": digest((root / "snapshot-inventory.json").read_bytes()),
        "account_cases": 218, "duel_cases": 7, "complete_reports_equal": 450,
        "accepted_judgments": judgments, "comparisons": comparisons,
    }
    (output / "comparison.json").write_text(json.dumps(result, sort_keys=True, indent=2) + "\n")
    print("Legacy compatibility: 218 account + 7 Duel inputs; all 450 complete reports byte-identical; four accepted judgment hashes unchanged.")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("oracle", type=Path)
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[1]
    output = repo / "target/replacement-evidence/legacy"
    oracle = args.oracle.resolve(strict=True)
    assert not oracle.is_relative_to(output) and not output.is_relative_to(oracle)
    regenerate(oracle, output, repo / "target/debug/quorum")


if __name__ == "__main__":
    main()
