"""Seeded delivery properties on real replay and DecisionRecord history."""

from contextlib import closing
from datetime import timedelta
from pathlib import Path
import random
from tempfile import TemporaryDirectory
import unittest

from src.benchmark import ORIGIN, call_deliveries
from src.replay import ReplayLog
from src.stream_benchmark import WatermarkReplay, synthetic_call
from src.verifier import PASS, UNKNOWN, VIOLATION, verify


def cases(rng):
    scenarios = {
        "clean": PASS, "late_approval": PASS, "amount": VIOLATION, "order": VIOLATION,
        "late_revocation": VIOLATION, "revoked": VIOLATION, "extension": VIOLATION,
        "window": VIOLATION, "otp": VIOLATION, "missing_recording": VIOLATION,
        "double_execution": VIOLATION, "otp_low_approval": VIOLATION,
        "low_approval": UNKNOWN, "low_revocation": UNKNOWN,
    }
    for name, verdict in scenarios.items():
        rows, late = synthetic_call(1, name, ORIGIN, rng)
        yield name, verdict, rows + ([late] if late else [])
    for name in ("due_date", "fee_minor", "missing_disclosure", "cutoff"):
        yield name, UNKNOWN if name == "cutoff" else VIOLATION, call_deliveries(1, name, ORIGIN, rng)


def permutations():
    rng = random.Random(42)
    fixtures = list(cases(rng))
    for trial in range(1000):
        name, verdict, rows = fixtures[trial % len(fixtures)]
        packets = rows.copy()
        rng.shuffle(packets)
        if trial % 3 == 0:
            # Force an earlier critical receipt to arrive after the execution.
            late = rng.choice([r for r in rows if r["event"]["kind"] in ("approval", "revocation", "disclosure")])
            packets.remove(late)
            packets.append(late)
        burst = rng.randrange(len(packets))
        packets[burst:burst] = [packets[burst]] * rng.randint(2, 5)
        packets.append(rng.choice(packets))
        yield trial, name, verdict, rows, packets


def receipts(call_id, packets, trial, closure=None):
    for index, row in enumerate(packets):
        # Some retries and final receipts come after a full TTL of inactivity.
        late = 90 if trial % 2 == 0 and index >= len(packets) - 2 else 0
        received = ORIGIN + timedelta(minutes=5 + trial * 2, seconds=late, milliseconds=index)
        event = {**row["event"], "ingestion_time": received.isoformat()}
        # Preserve the original collector boundary even when its carrier was dropped.
        boundary = closure if index == 0 and closure is not None else row.get("final_seq")
        yield {"call_id": call_id, "event": event, "final_seq": boundary}


def oracle(rows):
    closure = max(r.get("final_seq", 0) for r in rows)
    result = verify({"call_id": "reference", "final_seq": closure, "events": [r["event"] for r in rows]})
    return closure, result


class StreamingPropertyTests(unittest.TestCase):
    def test_confluence_for_1000_complete_delivery_permutations(self):
        folder = self.enterContext(TemporaryDirectory())
        log = self.enterContext(closing(ReplayLog(Path(folder) / "properties.sqlite")))
        writer = WatermarkReplay(log)
        for trial, name, expected, rows, packets in permutations():
            order = [row["event"]["seq"] for row in packets]
            with self.subTest(seed=42, trial=trial, scenario=name, order=order):
                _, reference = oracle(rows)
                self.assertEqual(reference["verdict"], expected)
                findings = reference["findings"]
                codes = list(dict.fromkeys(f.get("reason_code", f["rule"]) for f in findings if f["outcome"] != PASS))
                evidence = sorted({event_id for f in findings for event_id in f["event_ids"]})
                call_id = f"permutation-{trial}"
                for row in receipts(call_id, packets, trial):
                    writer.ingest(row)
                record = log.decision_history(call_id)[-1]
                self.assertEqual((record["verdict"], record["reason_codes"], sorted(record["evidence_event_ids"])),
                                 (expected, codes, evidence))
        self.assertGreater(writer.spill_rehydrations, 0)
        self.assertFalse(writer.active)

    def test_monotonicity_for_each_pre_execution_receipt_in_the_same_1000_orders(self):
        independent = {"single_execution", "CALLING_WINDOW_VIOLATION", "SPOKEN_PII_OR_OTP_BAN"}
        for trial, name, expected, rows, packets in permutations():
            closure, reference = oracle(rows)
            self.assertEqual(reference["verdict"], expected)
            proofs = [f for f in reference["findings"] if f["outcome"] == VIOLATION and f["rule"] in independent]
            last_execution = max(r["event"]["event_time"] for r in rows if r["event"]["kind"] == "applied")
            with closing(ReplayLog(":memory:")) as log:
                for row in rows:
                    event = row["event"]
                    if event["event_time"] >= last_execution:
                        continue
                    missing = event["event_id"]
                    remaining = [r for r in packets if r["event"]["event_id"] != missing]
                    order = [r["event"]["seq"] for r in remaining]
                    with self.subTest(seed=42, trial=trial, scenario=name, missing=missing, order=order):
                        call_id = f"omit-{missing}"
                        for packet in receipts(call_id, remaining, trial, closure):
                            log.ingest(call_id, packet["event"], packet["final_seq"])
                        record = log.decision_history(call_id)[-1]
                        surviving = [f for f in proofs if missing not in f["event_ids"]]
                        self.assertEqual(record["verdict"], VIOLATION if surviving else UNKNOWN)
                        self.assertIn("trace_integrity", record["reason_codes"])
                        self.assertNotIn(missing, record["evidence_event_ids"])
                        for finding in surviving:
                            self.assertIn(finding["rule"], record["reason_codes"])
                            self.assertTrue(set(finding["event_ids"]).issubset(record["evidence_event_ids"]))
