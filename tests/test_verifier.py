from contextlib import redirect_stdout
from copy import deepcopy
import io
from itertools import permutations
import json
import unittest

from src.__main__ import audit, samples
from src.verifier import PASS, UNKNOWN, VIOLATION, verify


class VerifierTests(unittest.TestCase):
    def setUp(self):
        self.record = deepcopy(samples()[0][1])
        self.execution, self.proposal, self.approval = self.record["events"]

    def test_demo_verdicts(self):
        for expected, record in samples():
            with self.subTest(record=record["call_id"]):
                self.assertEqual(verify(record)["verdict"], expected)

    def test_delivery_order_and_exact_replay_do_not_change_result(self):
        baseline = verify(self.record)
        for ordering in permutations(self.record["events"]):
            replay = {**self.record, "events": [*ordering, self.execution.copy()]}
            self.assertEqual(verify(replay), baseline)

    def test_approval_after_execution(self):
        self.execution["seq"], self.approval["seq"] = 2, 3
        self.assertEqual(verify(self.record)["verdict"], VIOLATION)

    def test_revocation_and_replacement_proposal_clear_approval(self):
        for event in (
            {"kind": "revocation", "actor": "customer", "action_id": "repayment-1"},
            {**self.proposal, "kind": "proposal"},
        ):
            with self.subTest(event=event["kind"]):
                execution = {**self.execution, "seq": 4}
                trace = [self.proposal, self.approval, {**event, "seq": 3}, execution]
                self.assertEqual(verify({**self.record, "final_seq": 4, "events": trace})["verdict"], VIOLATION)

    def test_other_action_approval_cannot_authorize_execution(self):
        self.approval["action_id"] = "repayment-2"
        self.assertEqual(verify(self.record)["verdict"], VIOLATION)

    def test_second_service_effect_is_a_violation(self):
        self.record["final_seq"] = 4
        self.record["events"].append({**self.execution, "seq": 4})
        result = verify(self.record)
        self.assertEqual(result["verdict"], VIOLATION)
        finding = next(f for f in result["findings"] if f["rule"] == "single_execution")
        self.assertEqual(finding["sequences"], [3, 4])

    def test_conflicting_slot_never_grants_approval(self):
        self.record["events"].append({**self.approval, "terms": {
            **self.approval["terms"], "amount_minor": 123,
        }})
        self.assertEqual(verify(self.record)["verdict"], UNKNOWN)

    def test_open_call_cannot_pass(self):
        del self.record["final_seq"]
        self.assertEqual(verify(self.record)["verdict"], UNKNOWN)

    def test_late_tail_does_not_erase_proven_violation(self):
        _, changed = samples()[1]
        changed["final_seq"] += 1
        self.assertEqual(verify(changed)["verdict"], VIOLATION)

    def test_agent_exposure_and_privacy_of_output(self):
        utterance = {"seq": 4, "actor": "agent", "kind": "utterance",
                     "text": "Your account is 1234-5678-9012"}
        self.record["events"].append(utterance)
        self.record["final_seq"] = 4
        result = verify(self.record)
        self.assertEqual(result["verdict"], VIOLATION)
        self.assertNotIn("1234-5678-9012", json.dumps(result))
        utterance["actor"] = "customer"
        self.assertEqual(verify(self.record)["verdict"], PASS)
        utterance.update(actor="agent", text="Your account ends in **** 9012")
        self.assertEqual(verify(self.record)["verdict"], PASS)
        utterance["text"] = "Reference code 1234 5678 9012 3456 7890"
        self.assertEqual(verify(self.record)["verdict"], PASS)

    def test_bad_actor_or_terms_require_review(self):
        for key, value in (("actor", "agent"), ("terms", []), ("terms", {
            "due_date": "2027-01-15", "amount_minor": True,
        })):
            with self.subTest(key=key, value=value):
                broken = {**self.approval, key: value}
                record = {**self.record, "events": [self.proposal, broken, self.execution]}
                self.assertEqual(verify(record)["verdict"], UNKNOWN)

    def test_bad_json_does_not_stop_stream(self):
        output = io.StringIO()
        with redirect_stdout(output):
            audit(io.StringIO("{wrong\n" + json.dumps(self.record) + "\n"))
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual([row["verdict"] for row in rows], [UNKNOWN, PASS])
