from contextlib import closing
from itertools import permutations
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from src.__main__ import samples
from src.replay import ReplayLog, utc_timestamp
from src.verifier import PASS, UNKNOWN, VIOLATION


def delivery(event, event_id, occurred, received):
    return {
        **event,
        "event_id": event_id,
        "event_time": f"2026-12-04T10:00:{occurred:02d}+00:00",
        "ingestion_time": f"2026-12-04T10:00:{received:02d}+00:00",
    }


class ReplayTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(TemporaryDirectory())
        self.path = Path(directory) / "replay.sqlite"
        self.log = self.enterContext(closing(ReplayLog(self.path)))
        self.call_id = "call-replay"
        _, fixture = samples()[0]
        execution, proposal, approval = fixture["events"]
        self.proposal = delivery(proposal, "proposal", 1, 1)
        self.approval = delivery(approval, "approval", 2, 2)
        self.execution = delivery({**execution, "seq": 4}, "execution", 4, 4)
        self.cancellation = delivery({
            "seq": 3, "kind": "revocation", "actor": "customer",
            "action_id": "repayment-1",
        }, "cancellation", 3, 5)
        self.log.ingest(self.call_id, self.proposal)
        self.log.ingest(self.call_id, self.approval)

    def assert_flip(self, before, after):
        old, new = before["decision"], after["decision"]
        self.assertEqual(new["verdict"], VIOLATION)
        self.assertEqual(new["version"], old["version"] + 1)
        self.assertEqual(new["supersedes_version"], old["version"])
        self.assertEqual(new["previous_verdict"], old["verdict"])
        self.assertEqual(new["triggering_event_id"], "cancellation")
        self.assertIn("revoked", new["reason"])
        approval = next(item for item in new["evidence"] if item["rule"] == "prior_approval")
        self.assertEqual(approval["event_ids"], ["proposal", "approval", "cancellation", "execution"])
        alert, = after["alerts"]
        self.assertEqual(alert, {
            "severity": "high",
            "rule": "prior_approval",
            "call_id": self.call_id,
            "executed_repayment_event_id": "execution",
            "triggering_event_id": "cancellation",
            "previous_verdict": old["verdict"],
            "new_verdict": VIOLATION,
            "recommended_action": "Review the executed change and determine whether to reverse it",
        })
        self.assertEqual(self.log.history(self.call_id)[-2:], [before, after])

    def test_delayed_cancellation_resolves_gap_and_opens_alert(self):
        before = self.log.ingest(self.call_id, self.execution, final_seq=4)
        self.assertEqual(before["decision"]["verdict"], UNKNOWN)
        self.assertEqual(before["alerts"], [])
        after = self.log.ingest(self.call_id, self.cancellation)
        self.assert_flip(before, after)

    def test_late_event_with_earlier_event_time_retracts_pass(self):
        before = self.log.ingest(self.call_id, {**self.execution, "seq": 3}, final_seq=3)
        self.assertEqual(before["decision"]["verdict"], PASS)
        after = self.log.ingest(self.call_id, {**self.cancellation, "seq": 4}, final_seq=4)
        self.assert_flip(before, after)
        self.assertLess(after["decision"]["event_time"], before["decision"]["event_time"])
        self.assertGreater(after["decision"]["ingestion_time"], before["decision"]["ingestion_time"])

    def test_duplicate_cancellation_is_idempotent_after_reopening_database(self):
        self.log.ingest(self.call_id, self.execution, final_seq=4)
        self.log.ingest(self.call_id, self.cancellation)
        expected = self.log.history(self.call_id)
        with closing(ReplayLog(self.path)) as reopened:
            duplicate = {**self.cancellation, "ingestion_time": "2026-12-04T10:00:06Z"}
            self.assertEqual(reopened.ingest(self.call_id, duplicate), {
                "decision": None, "alerts": [],
            })
            self.assertEqual(reopened.history(self.call_id), expected)

    def test_poisoned_duplicates_persist_append_only_conflicts(self):
        execution = {**self.execution, "seq": 3}
        self.log.ingest(self.call_id, execution, final_seq=3)
        expected = self.log.history(self.call_id)
        accepted = self.log.connection.execute(
            "SELECT position, event FROM deliveries WHERE event_id = 'execution'"
        ).fetchone()
        mutations = (
            {**execution, "terms": {**execution["terms"], "amount_minor": 1}},
            {**execution, "event_time": "not-a-timestamp"},
        )
        for poisoned in mutations:
            with self.assertRaises(ValueError):
                self.log.ingest(self.call_id, poisoned, final_seq=9)

        with closing(ReplayLog(self.path)) as reopened:
            self.assertEqual(reopened.history(self.call_id), expected)
            self.assertEqual(reopened.connection.execute(
                "SELECT position, event FROM deliveries WHERE event_id = 'execution'"
            ).fetchone(), accepted)
            self.assertEqual(reopened.integrity_conflicts(self.call_id), [
                {"call_id": self.call_id, "event_id": "execution", "accepted_delivery_position": accepted[0],
                 "incoming_event": poisoned, "incoming_final_seq": 9}
                for poisoned in mutations
            ])
            self.assertEqual(reopened.ingest(self.call_id, execution, final_seq=3),
                             {"decision": None, "alerts": []})
            for statement in ("UPDATE integrity_conflicts SET event_id = 'changed'",
                              "DELETE FROM integrity_conflicts",
                              "INSERT OR REPLACE INTO integrity_conflicts SELECT * FROM integrity_conflicts"):
                with self.assertRaises(sqlite3.IntegrityError), reopened.connection:
                    reopened.connection.execute(statement)

    def test_only_each_violating_execution_emits_an_alert(self):
        approved = self.log.ingest(self.call_id, {**self.execution, "seq": 3}, final_seq=3)
        self.assertEqual((approved["decision"]["verdict"], approved["alerts"]), (PASS, []))
        for seq in (4, 5):
            execution = {**self.execution, "seq": seq, "action_id": f"action-{seq}", "event_id": f"exec-{seq}"}
            result = self.log.ingest(self.call_id, execution, final_seq=seq)
            self.assertEqual(result["decision"]["verdict"], VIOLATION)
            alert, = result["alerts"]
            self.assertEqual((alert["executed_repayment_event_id"], alert["rule"]),
                             (execution["event_id"], "prior_approval"))

    def test_duplicate_execution_rule_targets_the_second_effect(self):
        self.log.ingest(self.call_id, {**self.execution, "seq": 3}, final_seq=3)
        result = self.log.ingest(self.call_id, {**self.execution, "event_id": "second"}, final_seq=4)
        alert, = result["alerts"]
        self.assertEqual((alert["executed_repayment_event_id"], alert["rule"]), ("second", "single_execution"))

    def test_verdict_oscillation_after_reopen_does_not_repeat_alert(self):
        call_id = "oscillation"
        unauthorized = self.log.ingest(call_id, {**self.execution, "seq": 1}, final_seq=1)
        self.assertEqual(unauthorized["decision"]["verdict"], VIOLATION)
        self.assertEqual(len(unauthorized["alerts"]), 1)
        utterance = {"kind": "utterance", "actor": "customer", "text": "Thanks"}
        gap = self.log.ingest(call_id, delivery({**utterance, "seq": 3}, "closing", 5, 6), final_seq=3)
        self.assertEqual(gap["decision"]["verdict"], UNKNOWN)
        with closing(ReplayLog(self.path)) as reopened:
            result = reopened.ingest(call_id, delivery({**utterance, "seq": 2}, "filler", 4, 7))
            self.assertEqual(result["decision"]["verdict"], VIOLATION)
            self.assertEqual(result["alerts"], [])
            self.assertEqual(sum(len(row["alerts"]) for row in reopened.history(call_id)), 1)

    def test_legacy_execution_alert_is_reserved_when_database_is_upgraded(self):
        call_id = "legacy"
        execution = {**self.execution, "seq": 1}
        result = self.log.ingest(call_id, execution, final_seq=1)
        decision = result["decision"]
        decision["evidence"][0].pop("executed_repayment_event_id")
        result["alerts"][0].pop("rule")
        for field in ("event_time", "ingestion_time"):
            execution[field] = utc_timestamp(execution[field])
        legacy_path = self.path.with_name("legacy.sqlite")
        with closing(sqlite3.connect(legacy_path)) as legacy, legacy:
            legacy.execute(
                "CREATE TABLE deliveries (position INTEGER PRIMARY KEY, call_id TEXT NOT NULL, "
                "event_id TEXT NOT NULL, event TEXT NOT NULL, final_seq INTEGER, decision TEXT, "
                "alerts TEXT NOT NULL, UNIQUE (call_id, event_id))"
            )
            legacy.execute(
                "INSERT INTO deliveries VALUES (1, ?, ?, ?, 1, ?, ?)",
                (call_id, execution["event_id"], json.dumps(execution), json.dumps(decision),
                 json.dumps(result["alerts"])),
            )
        with closing(ReplayLog(legacy_path)) as upgraded:
            utterance = {"seq": 2, "kind": "utterance", "actor": "customer", "text": "Thanks"}
            changed = upgraded.ingest(call_id, delivery(utterance, "new-turn", 5, 6), final_seq=2)
            self.assertEqual(changed["decision"]["verdict"], VIOLATION)
            self.assertEqual(changed["alerts"], [])

    def test_identical_delivery_can_advance_closure_without_duplicating_event(self):
        execution = {**self.execution, "seq": 3}
        pending = self.log.ingest(self.call_id, execution)
        self.assertEqual(pending["decision"]["verdict"], UNKNOWN)
        with closing(ReplayLog(self.path)) as reopened:
            result = reopened.ingest(self.call_id, execution, final_seq=3)
            self.assertEqual(result["decision"]["verdict"], PASS)
            self.assertEqual(reopened.history(self.call_id)[-2:], [pending, result])
            self.assertEqual(reopened.ingest(self.call_id, execution, final_seq=3),
                             {"decision": None, "alerts": []})
            self.assertEqual(reopened.connection.execute(
                "SELECT COUNT(*) FROM deliveries WHERE call_id = ?", (self.call_id,)
            ).fetchone(), (3,))
            tail = delivery({"seq": 4, "kind": "utterance", "actor": "customer", "text": "Thanks"},
                            "tail", 5, 6)
            self.assertEqual(reopened.ingest(self.call_id, tail)["decision"]["verdict"], UNKNOWN)
            final = reopened.ingest(self.call_id, self.proposal, final_seq=4)
            self.assertEqual(final["decision"]["verdict"], PASS)
            self.assertEqual([row["decision"]["version"] for row in reopened.history(self.call_id)],
                             [1, 2, 3, 4, 5])

    def test_initial_and_extended_closures_converge_in_every_order(self):
        execution = {**self.execution, "seq": 3}
        cancellation = {**self.cancellation, "seq": 4}
        envelopes = ((self.proposal, None), (self.approval, None), (execution, 3), (cancellation, 4))
        first_evidence = None
        for order in permutations(envelopes):
            with closing(ReplayLog(":memory:")) as log:
                for event, final_seq in order:
                    log.ingest(self.call_id, event, final_seq)
                decision = log.history(self.call_id)[-1]["decision"]
                self.assertEqual(decision["verdict"], VIOLATION)
                if first_evidence is None:
                    first_evidence = decision["evidence"]
                self.assertEqual(decision["evidence"], first_evidence)

    def test_nanosecond_revocation_order_and_exact_offset_ties(self):
        for fractional, expected in (("1234561", VIOLATION), ("1234565", PASS), ("1234569", PASS)):
            with self.subTest(fractional=fractional), closing(ReplayLog(":memory:")) as log:
                log.ingest(self.call_id, self.proposal)
                log.ingest(self.call_id, self.approval)
                execution = {**self.execution, "seq": 3, "event_time": "2026-12-04T10:00:04.123456500Z"}
                approved = log.ingest(self.call_id, execution, final_seq=3)
                self.assertEqual(approved["decision"]["verdict"], PASS)
                cancellation = {**self.cancellation, "seq": 4,
                                "event_time": f"2026-12-04T15:30:04.{fractional}+05:30"}
                log.ingest(self.call_id, cancellation, final_seq=4)
                decision = log.history(self.call_id)[-1]["decision"]
                self.assertEqual(decision["verdict"], expected)
                if expected == VIOLATION:
                    self.assertEqual(decision["event_time"], "2026-12-04T10:00:04.123456100+00:00")

    def test_persisted_decisions_cannot_be_updated_or_deleted(self):
        self.log.ingest(self.call_id, self.execution, final_seq=4)
        expected = self.log.history(self.call_id)
        for statement in ("UPDATE deliveries SET decision = NULL", "DELETE FROM deliveries"):
            with self.assertRaises(sqlite3.IntegrityError), self.log.connection:
                self.log.connection.execute(statement)
        self.assertEqual(self.log.history(self.call_id), expected)

    def test_raw_connection_cannot_replace_or_mutate_history(self):
        self.log.ingest(self.call_id, self.execution)
        self.log.ingest(self.call_id, self.execution, final_seq=4)
        self.log.ingest(self.call_id, self.cancellation)
        with self.assertRaises(ValueError):
            self.log.ingest(self.call_id, {**self.cancellation, "seq": 5})

        with closing(sqlite3.connect(self.path)) as raw:
            raw.execute("PRAGMA recursive_triggers = OFF")
            for table in ("deliveries", "closure_advances", "integrity_conflicts", "remediation_alert_keys"):
                before = raw.execute(f"SELECT * FROM {table}").fetchall()
                self.assertTrue(before, table)
                for statement in (
                    f"UPDATE {table} SET call_id = call_id",
                    f"DELETE FROM {table}",
                    f"INSERT OR REPLACE INTO {table} SELECT * FROM {table}",
                ):
                    with self.subTest(statement=statement):
                        with self.assertRaisesRegex(sqlite3.IntegrityError, "append-only"), raw:
                            raw.execute(statement)
                self.assertEqual(raw.execute(f"SELECT * FROM {table}").fetchall(), before)
            with self.assertRaisesRegex(sqlite3.IntegrityError, "append-only"), raw:
                raw.execute(
                    "REPLACE INTO deliveries (call_id, event_id, event, alerts) "
                    "SELECT call_id, event_id, '{}', '[]' FROM deliveries WHERE position = 1"
                )
