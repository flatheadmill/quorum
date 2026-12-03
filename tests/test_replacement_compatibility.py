import copy
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import replacement_compatibility as compatibility

IMPLEMENTATION = {**compatibility.OLD_IMPLEMENTATION, "dirty": True, "source_sha256": "f" * 64}


def row(what, why, when=1, **fields):
    return {"seq": 0, "when": when, "who": "node:0" if what in {"dispatch", "desire", "close"} else "bench", "what": what, "why": why, **fields}


def encoded(rows):
    for index, item in enumerate(rows):
        item["seq"] = index
    return b"".join((json.dumps(item, separators=(",", ":"), ensure_ascii=False) + "\n").encode() for item in rows)


def fixture(paxos=False, commit=False):
    config = {"acceptors": [0], "learners": [0], "proposers": [0], "active_proposer": 0, "from_slot": 0, "initial_round": 1, "initial_state": "empty"} if paxos else {"count": 1}
    header = row("header", "configuration", when=0, acceptors=[0] if paxos else [], clock="logical_tick", implementation=compatibility.OLD_IMPLEMENTATION, nodes=[{"node": 0, "algorithm": "multi-paxos" if paxos else "ping-pong", "config": config}], scenario="comparison-fixture", schema=1, seed=42, world={"base_latency": 1, "jitter": 0, "tick_interval": 1, "deadlock_threshold": 10})
    payload = {"type": "prepare", "ballot": [1, 0], "from_slot": 0} if paxos else {"value": {"incarnation": 9, "desire_id": 17, "what": "user data", "text": "λ"}}
    effect = {"node": 0, "parent_input_id": 0, "desire_id": 0}
    effect.update({"slot": 0, "entry": "chosen"} if commit else {"to": 0, "message": payload})
    why = "commit" if commit else "send"
    attempt_extra = {} if commit else {"message_id": 0}
    result_extra = {} if commit else {"delay": 1, "send_tick": 1, "deliver_tick": 2}
    old = [
        header,
        row("spawn", "node", when=0, node=0),
        row("advance", "tick"),
        row("dispatch", "tick", input_id=0, to=0),
        row("desire", why, **effect),
        row("close", "receive", node=0, input_id=0, count=1),
        row("attempt", why, **effect, **attempt_extra),
        row("result", why, **effect, **attempt_extra, outcome="fulfilled", reason=None, **result_extra),
    ]
    if not commit:
        envelope = {"message_id": 0, "parent_desire_id": 0, "from": 0, "to": 0, "message": payload, "send_tick": 1, "deliver_tick": 2}
        old += [row("advance", "tick", when=2), row("arrive", "message", when=2, **envelope), row("dispatch", "message", when=2, input_id=1, **envelope), row("close", "receive", when=2, node=0, input_id=1, count=0)]
    new = copy.deepcopy(old)
    new[0]["schema"] = 2
    new[0]["implementation"] = IMPLEMENTATION
    if paxos:
        new[0]["nodes"][0]["config"]["contract"] = compatibility.CONTRACT
        for item in new[1:]:
            for field in ("desire_id", "parent_desire_id"):
                if field in item:
                    item[field] += 1
        saved = {"node": 0, "parent_input_id": 0, "desire_id": 0, "record": {"record": "campaign_reserved", "ballot": [1, 0]}}
        new.insert(4, row("desire", "save", **saved))
        close = next(index for index, item in enumerate(new) if item["what"] == "close")
        new[close]["count"] += 1
        new[close + 1:close + 1] = [row("attempt", "save", **saved), row("result", "save", **saved, outcome="fulfilled", reason=None)]
    for item in new[1:]:
        what, why = item["what"], item["why"]
        if what in {"spawn", "dispatch", "desire", "close", "attempt", "result"}:
            item["incarnation"] = 0
        if (what in {"attempt", "result"} and why == "send") or (what in {"arrive", "dispatch", "drop"} and why == "message"):
            item["from_incarnation"] = 0
        if what in {"arrive", "dispatch"} and why == "message":
            item["to_incarnation"] = 0
        if what == "spawn":
            item.update(input_id=None, abandoned_desires=[])
        if what == "result" and why == "commit":
            item["classification"] = "first_claim"
    return old, new


class CompatibilityProjection(unittest.TestCase):
    def compare(self, old, new):
        return compatibility.compare(encoded(old), encoded(new), IMPLEMENTATION)

    def test_only_verified_witness_fields_are_removed_and_payload_collisions_survive(self):
        old, new = fixture()
        report = self.compare(old, new)
        self.assertEqual(report["projected_body_sha256"], report["reference_body_sha256"])
        self.assertEqual(report["removed_reservation_rows"], 0)
        self.assertEqual(report["verified_first_incarnation_fields"]["to_incarnation"], 2)
        changed = copy.deepcopy(new)
        next(item for item in changed if item["what"] == "desire")["message"]["value"]["incarnation"] = 0
        with self.assertRaisesRegex(AssertionError, "body differs"):
            self.compare(old, changed)

    def test_reservation_triple_close_count_and_desire_ancestry_are_projected_together(self):
        old, new = fixture(paxos=True)
        report = self.compare(old, new)
        self.assertEqual(report["removed_reservation_desire_ids"], [0])
        self.assertEqual(report["removed_reservation_rows"], 3)
        self.assertEqual(report["current_rows"] - report["reference_rows"], 3)
        self.assertEqual(report["projected_body_sha256"], report["reference_body_sha256"])

    def test_wrong_reservation_identity_time_shape_or_fulfillment_is_not_erased(self):
        for field, value in [("node", 0.0), ("parent_input_id", 0.0), ("desire_id", 0.0), ("when", 2), ("extra", "not allowlisted"), ("outcome", "refused"), ("reason", "uncertain")]:
            with self.subTest(field=field):
                old, new = fixture(paxos=True)
                saved = next(item for item in new if item["what"] == "result" and item["why"] == "save")
                saved[field] = value
                with self.assertRaises(AssertionError):
                    self.compare(old, new)
        old, new = fixture(paxos=True)
        new.remove(next(item for item in new if item["what"] == "result" and item["why"] == "save"))
        with self.assertRaisesRegex(AssertionError, "complete desire/attempt/result"):
            self.compare(old, new)

    def test_first_claim_is_the_only_allowlisted_commit_classification(self):
        old, new = fixture(commit=True)
        self.assertEqual(self.compare(old, new)["verified_first_incarnation_fields"]["commit_result.classification"], 1)
        for classification in ("relearning", "duplicate", "conflict"):
            changed = copy.deepcopy(new)
            next(item for item in changed if item["what"] == "result")["classification"] = classification
            with self.assertRaisesRegex(AssertionError, "first claim"):
                self.compare(old, changed)

    def test_nontrivial_or_noninteger_incarnations_are_not_normalized(self):
        for value in (1, 0.0, False):
            old, new = fixture()
            new[1]["incarnation"] = value
            with self.assertRaisesRegex(AssertionError, "nontrivial"):
                self.compare(old, new)

    def test_header_build_configuration_and_unknown_fields_are_not_blanket_stripped(self):
        for change in ("build", "seed", "config", "extra"):
            old, new = fixture()
            if change == "build":
                new[0]["implementation"] = compatibility.OLD_IMPLEMENTATION
            elif change == "seed":
                new[0]["seed"] += 1
            elif change == "config":
                new[0]["nodes"][0]["config"]["count"] += 1
            else:
                new[0]["extra"] = "not metadata"
            with self.subTest(change=change), self.assertRaises(AssertionError):
                self.compare(old, new)

    def test_unlisted_body_fields_and_noninteger_references_are_not_repaired(self):
        for field, value in (("extra", 1), ("desire_id", 0.0)):
            old, new = fixture()
            next(item for item in new if item["what"] == "attempt")[field] = value
            with self.assertRaises(AssertionError):
                self.compare(old, new)
        old, new = fixture(paxos=True)
        next(item for item in new if item["what"] == "close")["count"] += 1
        with self.assertRaisesRegex(AssertionError, "close count"):
            self.compare(old, new)


if __name__ == "__main__":
    unittest.main()
