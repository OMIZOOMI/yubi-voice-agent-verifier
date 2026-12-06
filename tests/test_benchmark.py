from contextlib import closing
from datetime import timedelta
from io import StringIO
from pathlib import Path
import json
from random import Random
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from src.benchmark import ORIGIN, call_deliveries, measure_replay, write_stream
from src.replay import ReplayLog


class BenchmarkTests(unittest.TestCase):
    def test_jsonl_is_seeded_and_reproducible(self):
        with TemporaryDirectory() as folder:
            stream = Path(folder) / "stream.jsonl"
            write_stream(stream, 100, 42)
            expected = stream.read_bytes()
            write_stream(stream, 100, 42)
            self.assertEqual(stream.read_bytes(), expected)
            write_stream(stream, 100, 43)
            self.assertNotEqual(stream.read_bytes(), expected)

    def test_deliveries_overlap_and_reorder_across_calls(self):
        with TemporaryDirectory() as folder:
            stream = Path(folder) / "stream.jsonl"
            write_stream(stream, 100, 42)
            with stream.open(encoding="utf-8") as source:
                rows = [json.loads(line) for line in source]
        first_closure = next(index for index, row in enumerate(rows) if "final_seq" in row)
        self.assertEqual(len({row["call_id"] for row in rows[:first_closure]}), 100)
        latest_sequence = {}
        seen = set()
        out_of_order = set()
        for row in rows:
            call_id, event = row["call_id"], row["event"]
            key = (call_id, event["event_id"])
            if key in seen:
                continue
            seen.add(key)
            sequence = event["seq"]
            previous_max = latest_sequence.get(call_id, 0)
            if sequence < previous_max:
                out_of_order.add(call_id)
            latest_sequence[call_id] = max(previous_max, sequence)
        self.assertGreater(len(out_of_order), 1)
        self.assertLess(len(seen), len(rows))

    def test_cli_measures_persisted_verdicts_alerts_and_review(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            database = root / "benchmark.sqlite"
            report_file = root / "report.json"
            run = subprocess.run(
                [sys.executable, "-m", "src.benchmark", "--calls", "100", "--seed", "42",
                 "--sqlite-mode", "wal", "--db-path", str(database), "--out-json", str(report_file)],
                check=True, capture_output=True, text=True,
            )
            self.assertEqual(run.stderr, "")
            self.assertEqual(report_file.read_text(encoding="utf-8"), run.stdout)
            report = json.loads(run.stdout)
            self.assertEqual(report["sqlite"]["db_size_after_close_mb"],
                             database.stat().st_size / 1_000_000)
            self.assertFalse(database.with_name(database.name + "-wal").exists())
            with closing(sqlite3.connect(database)) as connection:
                persisted, = connection.execute("SELECT COUNT(*) FROM deliveries").fetchone()

        self.assertEqual(report["calls"], 100)
        self.assertEqual(report["sqlite"]["journal_mode"], "wal")
        self.assertEqual(report["unique_deliveries"], persisted)
        self.assertGreater(report["deliveries_processed"], persisted)
        self.assertEqual(report["final_verdicts"], {
            "pass": 75, "violation": 15, "insufficient_evidence": 10,
        })
        self.assertEqual(report["unclosed_calls"], 5)
        self.assertEqual(report["remediation_alerts"], 15)
        self.assertEqual(report["calls_with_confidence_review_findings"], 5)
        self.assertEqual(report["calls_routed_to_review"], 25)
        self.assertEqual(report["committed_deliveries_count"], persisted)
        self.assertEqual(report["duplicate_noop_deliveries_count"], report["deliveries_processed"] - persisted)
        self.assertEqual(report["first_durable_decision_count"], 100)
        self.assertTrue(report["first_durable_decision_includes_provisional"])
        self.assertEqual(report["late_cancellation_revision_count"], 6)
        self.assertEqual(report["late_cancellation_transitions_to_violation"], {
            "pass": 3, "insufficient_evidence": 3,
        })
        self.assertGreater(report["calls_per_second"], 0)
        self.assertGreater(report["process_peak_rss_bytes"], 0)
        self.assertEqual(report["process_peak_rss_phase"], "process high-water RSS through replay")
        self.assertIs(report["timing_traced"], False)
        self.assertNotIn("tracemalloc_peak_bytes", report)
        self.assertGreater(report["sqlite"]["main_db_bytes_before_close"], 0)
        self.assertGreater(report["sqlite"]["wal_bytes_before_close"], 0)
        for key in ("delivery", "committed_deliveries", "duplicate_noop_deliveries",
                    "first_durable_decision", "late_cancellation_revision"):
            latencies = report[f"{key}_latency_ms"]
            self.assertEqual(list(latencies.values()), sorted(latencies.values()))
        for load in report["headroom"]["loads"]:
            expected_load = 100_000 / (11 * 3600) * load["burst_multiplier"]
            self.assertAlmostEqual(load["required_calls_per_second"], expected_load)
            self.assertAlmostEqual(load["throughput_headroom_multiple"],
                                   report["calls_per_second"] / expected_load)

    def test_counts_closure_retry_and_late_revision_without_new_alert(self):
        rows = call_deliveries(1, "cancellation_extension", ORIGIN, Random(42))
        applied, revocation = rows[-2:]
        open_execution = {"call_id": applied["call_id"], "event": applied["event"]}
        second_revocation = {**revocation, "final_seq": 6, "event": {
            **revocation["event"], "event_id": "event-6", "seq": 6,
            "event_time": (ORIGIN + timedelta(seconds=15)).isoformat(),
        }}
        rows = [*rows[:3], open_execution, applied, applied, revocation, second_revocation]
        for offset, row in enumerate(rows, 30):
            row["event"]["ingestion_time"] = (ORIGIN + timedelta(seconds=offset)).isoformat()
        stream = StringIO("".join(json.dumps(row) + "\n" for row in rows))
        with closing(ReplayLog(":memory:")) as log:
            report = measure_replay(log, stream)
            history = log.history(applied["call_id"])
        self.assertEqual(report["deliveries_processed"], 8)
        self.assertEqual(report["committed_deliveries_count"], 7)
        self.assertEqual(report["duplicate_noop_deliveries_count"], 1)
        self.assertEqual(report["late_cancellation_revision_count"], 2)
        self.assertEqual(report["late_cancellation_transitions_to_violation"], {"pass": 1})
        self.assertEqual(history[-1]["decision"]["triggering_event_id"], "event-6")
        self.assertTrue(history[-2]["alerts"])
        self.assertEqual(history[-1]["alerts"], [])
