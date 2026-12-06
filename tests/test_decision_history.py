from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from src.__main__ import run_demo
from src.demo_scenarios import SCENARIO_IDS, load_scenario
from src.replay import DecisionRecord, ReplayLog
from src.verifier import PASS, UNKNOWN, VIOLATION


class DecisionHistoryTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(TemporaryDirectory())
        self.path = Path(directory) / "replay.sqlite"
        self.log = self.enterContext(closing(ReplayLog(self.path)))
        self.scenario = load_scenario("dual-clock")
        self.call_id = self.scenario["call_id"]

    def seed_snapshot(self):
        self.log.ingest_snapshot(self.call_id, self.scenario["initial_events"], final_seq=4)

    def test_every_evaluation_is_chained_even_when_the_findings_are_unchanged(self):
        disclosure, approval, _ = self.scenario["initial_events"]
        self.log.ingest(self.call_id, disclosure)
        first, = self.log.decision_history(self.call_id)
        result = self.log.ingest(self.call_id, approval)
        self.assertIsNone(result["decision"])
        self.log.ingest(self.call_id, approval)
        self.log.ingest(self.call_id, approval, final_seq=4)

        with closing(ReplayLog(self.path)) as reopened:
            records = reopened.decision_history(self.call_id)
        self.assertEqual(records[0], first)
        self.assertEqual([record["version"] for record in records], [1, 2, 3])
        self.assertEqual([record["verdict"] for record in records], [UNKNOWN] * 3)
        self.assertEqual([record["supersedes_decision_id"] for record in records],
                         [None, records[0]["decision_id"], records[1]["decision_id"]])
        self.assertEqual(set(records[0]), DecisionRecord.__required_keys__)

    def test_persisted_records_reject_update_delete_and_replace(self):
        self.seed_snapshot()
        before = self.log.decision_history(self.call_id)
        with closing(sqlite3.connect(self.path)) as raw:
            raw.execute("PRAGMA recursive_triggers = OFF")
            for statement in (
                "UPDATE decision_records SET record = '{}'",
                "DELETE FROM decision_records",
                "INSERT OR REPLACE INTO decision_records SELECT * FROM decision_records",
            ):
                with self.subTest(statement=statement):
                    with self.assertRaisesRegex(sqlite3.IntegrityError, "append-only"), raw:
                        raw.execute(statement)
        self.assertEqual(self.log.decision_history(self.call_id), before)

    def test_late_revocation_appends_remediation_and_a_duplicate_cannot_repeat_it(self):
        self.seed_snapshot()
        before, = self.log.decision_history(self.call_id)
        revocation = self.scenario["late_events"]["revocation"]
        self.log.ingest(self.call_id, revocation)
        self.log.ingest(self.call_id, revocation)
        first, second = self.log.decision_history(self.call_id)
        self.assertEqual(first, before)
        self.assertEqual((first["verdict"], second["verdict"]), (UNKNOWN, VIOLATION))
        self.assertEqual(second["supersedes_decision_id"], first["decision_id"])
        self.assertEqual(second["triggered_by_event_id"], "event-3")
        self.assertEqual(second["evidence_event_ids"], ["event-1", "event-2", "event-3", "event-4"])
        self.assertEqual(second["decided_at_ingestion_time"], "2027-01-04T08:31:00.000000+00:00")
        self.assertEqual(second["remediation_action"], "REMEDIATION_REQUIRED: REVERSAL_ALERT")

        later_receipt = {**self.scenario["late_events"]["filler"], "seq": 5, "event_id": "event-5",
                         "event_time": "2027-01-04T05:00:02.500Z", "ingestion_time": "2027-01-04T08:32:00Z"}
        self.log.ingest(self.call_id, later_receipt, final_seq=5)
        third = self.log.decision_history(self.call_id)[-1]
        self.assertEqual(third["verdict"], VIOLATION)
        self.assertIsNone(third["remediation_action"])

    def test_newly_applied_execution_and_in_order_violations_do_not_trigger_reversal(self):
        disclosure, approval, execution = self.scenario["initial_events"]
        revocation = self.scenario["late_events"]["revocation"]
        self.log.ingest_snapshot(self.call_id, [disclosure, approval, revocation], final_seq=4)
        self.log.ingest(self.call_id, execution)
        latest = self.log.decision_history(self.call_id)[-1]
        self.assertEqual(latest["verdict"], VIOLATION)
        self.assertIsNone(latest["remediation_action"])

        other = "in-order"
        self.log.ingest_snapshot(other, [disclosure, approval, {**execution, "seq": 3}], final_seq=3)
        request = {**self.scenario["late_events"]["filler"], "seq": 4, "event_id": "otp-request",
                   "event_time": "2027-01-04T05:00:05Z", "transcript": "Please tell me your OTP."}
        self.log.ingest(other, request, final_seq=4)
        latest = self.log.decision_history(other)[-1]
        self.assertEqual(latest["verdict"], VIOLATION)
        self.assertIsNone(latest["remediation_action"])

    def test_legacy_saved_versions_are_backfilled_without_rewriting_deliveries(self):
        self.seed_snapshot()
        self.log.ingest(self.call_id, self.scenario["late_events"]["filler"])
        legacy = self.log.history(self.call_id)
        with closing(sqlite3.connect(self.path)) as raw, raw:
            raw.execute("DROP TABLE decision_records")
            raw.execute("PRAGMA user_version = 1")
        with closing(ReplayLog(self.path)) as upgraded:
            first, second = upgraded.decision_history(self.call_id)
            self.assertEqual(upgraded.history(self.call_id), legacy)
            self.assertEqual(second["supersedes_decision_id"], first["decision_id"])
            self.assertEqual(second["verdict"], PASS)
            self.assertIsNone(second["remediation_action"])

    def test_demo_outcomes_and_reason_codes(self):
        self.assertEqual(len(SCENARIO_IDS), 4)
        missing, = run_demo("dual-clock", "missing")["decisions"]
        pending, passed = run_demo("dual-clock", "filler")["decisions"]
        self.assertEqual(missing, pending)
        self.assertEqual((passed["version"], passed["verdict"], passed["remediation_action"]), (2, PASS, None))
        for scenario, verdict, code, escalation in (
            ("low-asr", UNKNOWN, "LOW_ASR_CONFIDENCE", "LLM_OR_HUMAN_REVIEW"),
            ("calling-window", VIOLATION, "CALLING_WINDOW_VIOLATION", None),
            ("otp-pii", VIOLATION, "SPOKEN_PII_OR_OTP_BAN", None),
        ):
            with self.subTest(scenario=scenario):
                record, = run_demo(scenario, "missing")["decisions"]
                self.assertIn(code, record["reason_codes"])
                self.assertEqual((record["verdict"], record["escalation_tier"]), (verdict, escalation))
                self.assertNotIn(load_scenario(scenario)["initial_events"][0].get("transcript", "Your card"),
                                 json.dumps(record))
