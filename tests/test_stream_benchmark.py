from contextlib import closing
from datetime import timedelta
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from src.benchmark import ORIGIN, peak_rss_bytes
from src.demo_scenarios import load_scenario
from src.replay import REVERSAL_ALERT, ReplayLog
from src.stream_benchmark import WatermarkReplay, measure_stream
from src.verifier import PASS, UNKNOWN, VIOLATION


def receipt(call_id, event, seconds=0, final_seq=None):
    row = {"call_id": call_id, "event": {**event, "ingestion_time": (ORIGIN + timedelta(seconds=seconds)).isoformat()}}
    if final_seq is not None:
        row["final_seq"] = final_seq
    return row


class WatermarkTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.log = self.enterContext(closing(ReplayLog(directory / "stream.sqlite")))
        self.scenario = load_scenario("dual-clock")
        self.disclosure, self.approval, self.applied = self.scenario["initial_events"]

    def test_expiry_persists_partial_state_and_late_evidence_supersedes_it_once(self):
        replay = WatermarkReplay(self.log, ttl_seconds=60)
        for event in self.scenario["initial_events"]:
            replay.ingest(receipt("late", event, 0.5, final_seq=4))
        before = self.log.decision_history("late")
        self.assertEqual(before[-1]["verdict"], UNKNOWN)

        # An unrelated completed call advances the ingestion clock to the TTL boundary.
        filler = {**self.scenario["late_events"]["filler"], "seq": 1}
        replay.ingest(receipt("other", filler, 60.499999, 1))
        self.assertIn("late", replay.active)
        replay.ingest(receipt("other", filler, 60.5, 1))
        self.assertFalse(replay.active)
        self.assertEqual(self.log.connection.execute("PRAGMA journal_mode").fetchone(), ("wal",))
        payload, = self.log.connection.execute("SELECT checkpoint FROM bench_calls WHERE call_id='late'").fetchone()
        state = json.loads(payload)
        self.assertEqual(state["closure"], 4)
        self.assertEqual([e["seq"] for e in state["events"]], [1, 2, 4])

        replay.ingest(receipt("late", self.applied, 61, 4))
        self.assertFalse(replay.active)
        self.assertEqual(replay.rehydrations, 0)
        late = self.scenario["late_events"]["revocation"]
        replay.ingest(receipt("late", late, 62))
        replay.ingest(receipt("late", late, 63))
        self.assertFalse(replay.active)
        self.assertEqual((replay.evictions, replay.rehydrations), (1, 1))
        after = self.log.decision_history("late")
        self.assertEqual(after[:-1], before)
        self.assertEqual(after[-1]["supersedes_decision_id"], before[-1]["decision_id"])
        self.assertEqual((after[-1]["verdict"], after[-1]["remediation_action"]), (VIOLATION, REVERSAL_ALERT))
        self.assertEqual(self.log.connection.execute(
            "SELECT checkpoint FROM bench_calls WHERE call_id='late'"
        ).fetchone(), (None,))

    def test_capacity_spill_resume_then_close_on_duplicate_with_extended_boundary(self):
        replay = WatermarkReplay(self.log, max_active=1)
        replay.ingest(receipt("first", self.disclosure))
        replay.ingest(receipt("other", self.disclosure))
        replay.ingest(receipt("first", self.approval))
        applied = {**self.applied, "seq": 3}
        replay.ingest(receipt("first", applied))
        replay.ingest(receipt("other", self.approval))
        replay.ingest(receipt("first", applied, final_seq=3))
        self.assertEqual((replay.peak_active, replay.evictions, replay.rehydrations), (1, 3, 3))
        self.assertEqual(list(replay.active), ["other"])
        replay.finish()
        self.assertFalse(replay.active)
        self.assertEqual(replay.evictions, 3)  # End-of-stream flush is separate.
        final = self.log.decision_history("first")
        self.assertEqual([r["verdict"] for r in final], [UNKNOWN, UNKNOWN, UNKNOWN, PASS])
        self.assertEqual(self.log.connection.execute(
            "SELECT COUNT(*) FROM deliveries WHERE call_id='first'"
        ).fetchone(), (3,))

    def test_consumes_one_line_at_a_time_and_counts_latest_verdict_per_call(self):
        def lines():
            for event in self.scenario["initial_events"]:
                yield json.dumps(receipt("resolved", event, final_seq=4))
            self.assertEqual(self.log.decision_history("resolved")[-1]["verdict"], UNKNOWN)
            yield json.dumps(receipt("open", self.disclosure, 70))
            yield json.dumps(receipt("resolved", self.scenario["late_events"]["filler"], 71))
            self.assertEqual(self.log.decision_history("resolved")[-1]["verdict"], PASS)
            yield json.dumps(receipt("resolved", self.scenario["late_events"]["filler"], 72))

        report = measure_stream(self.log, lines())
        self.assertEqual((report["calls"], report["events"], report["late_rehydrations"]), (2, 6, 1))
        self.assertEqual(report["final_verdicts"], {PASS: 1, VIOLATION: 0, UNKNOWN: 1})
        self.assertEqual(report["reversal_alerts"], 0)
        times = [t / 1e6 for t, in self.log.connection.execute("SELECT evaluation_ns FROM bench_calls ORDER BY 1")]
        self.assertEqual(report["call_latency_ms"], {50: times[0], 95: times[1], 99: times[1]})

    def test_smoke_cli_reports_all_2000_calls(self):
        run = subprocess.run([sys.executable, "-m", "src", "bench", "--calls", "2000"], check=True,
                             capture_output=True, text=True)
        table = dict(line.rsplit("  ", 1) for line in run.stdout.splitlines()[1:])
        numbers = {key.strip(): value.strip().replace(",", "") for key, value in table.items()}
        self.assertEqual(numbers["Total calls"], "2000")
        self.assertGreater(int(numbers["Total events processed"]), 10000)
        self.assertEqual([int(numbers[key]) for key in (PASS, VIOLATION, UNKNOWN)], [1140, 680, 180])
        self.assertEqual(int(numbers["Watermark evictions"]), 160)
        self.assertEqual(int(numbers["SQLite late rehydrations"]), 100)
        self.assertEqual(int(numbers["From watermark spills"]), 80)
        self.assertGreaterEqual(int(numbers["Reversal alerts"]), 60)
        for key in ("Replay wall time (s)", "Throughput (calls/s)", "Throughput (events/s)", "Peak RSS (MB)"):
            self.assertGreater(float(numbers[key]), 0)
        latency = [float(t) for t in numbers["Per-call evaluation p50 / p95 / p99 (ms)"].split(" / ")]
        self.assertEqual(len(latency), 3)
        self.assertGreater(latency[0], 0)
        self.assertEqual(latency, sorted(latency))

    def test_peak_rss_converts_platform_units(self):
        with patch("src.benchmark.resource.getrusage") as usage:
            usage.return_value.ru_maxrss = 4096
            for system, expected in (("darwin", 4096), ("linux", 4096 * 1024)):
                with self.subTest(system=system), patch("src.benchmark.sys.platform", system):
                    self.assertEqual(peak_rss_bytes(), expected)
