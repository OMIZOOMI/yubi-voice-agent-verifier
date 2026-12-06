from contextlib import closing
import random
import unittest

from src.replay import ReplayLog
from src.verifier import PASS, UNKNOWN, VIOLATION, verify


TERMS = {"due_date": "2027-01-15", "amount_minor": 250000, "fee_minor": 500}


def turn(seq, kind, actor, **fields):
    return {
        "seq": seq,
        "event_id": f"event-{seq}",
        "kind": kind,
        "actor": actor,
        **fields,
    }


def repayment(seq, kind, actor, **fields):
    return turn(seq, kind, actor, **{
        "action_id": "repayment", "terms": TERMS, **fields,
    })


DISCLOSURE = repayment(1, "disclosure", "agent")
APPROVAL = repayment(2, "approval", "customer")
EXECUTION = repayment(3, "applied", "repayment_service")
SMALL_TALK = turn(4, "utterance", "customer", text="Okay, thanks")


def audit(*events, final_seq=4, **options):
    return verify({"call_id": "audit", "events": list(events), "final_seq": final_seq}, **options)


class AdversarialTests(unittest.TestCase):
    def test_seeded_replay_permutations_with_duplicate_webhook_bursts(self):
        seed = 428
        rng = random.Random(seed)
        early_approval = {**APPROVAL, "seq": 1}
        late_disclosure = {**DISCLOSURE, "seq": 2}
        scenarios = [
            (PASS, [DISCLOSURE, APPROVAL, EXECUTION, SMALL_TALK]),
            (VIOLATION, [early_approval, late_disclosure, EXECUTION, SMALL_TALK]),
            (UNKNOWN, [DISCLOSURE, {**APPROVAL, "asr_confidence": 0.62}, EXECUTION, SMALL_TALK]),
        ]
        with closing(ReplayLog(":memory:")) as log:
            for expected, events in scenarios:
                events = [{**event, "event_time": f"2026-12-04T10:00:{event['seq']:02d}Z"}
                          for event in events]
                baseline = audit(*events)
                self.assertEqual(baseline["verdict"], expected)
                for trial in range(500):
                    deliveries = events + rng.choices(events, k=rng.randrange(1, 6))
                    rng.shuffle(deliveries)
                    call_id = f"permutation-{expected}-{trial}"
                    order = [event["event_id"] for event in deliveries]
                    with self.subTest(seed=seed, trial=trial, expected=expected, order=order):
                        seen = set()
                        for receipt, event in enumerate(deliveries, start=1):
                            timestamps = {
                                "ingestion_time": f"2026-12-04T10:01:{receipt:02d}Z",
                            }
                            result = log.ingest(call_id, {**event, **timestamps}, final_seq=4)
                            if event["event_id"] in seen:
                                self.assertEqual(result, {"decision": None, "alerts": []})
                            seen.add(event["event_id"])
                        decision = log.history(call_id)[-1]["decision"]
                        self.assertEqual(decision["verdict"], expected)
                        self.assertEqual(decision["evidence"], baseline["findings"])

    def test_consent_before_disclosure_has_exact_pointers(self):
        result = audit({**APPROVAL, "seq": 1}, {**DISCLOSURE, "seq": 2},
                       EXECUTION, SMALL_TALK)
        self.assertEqual(result["verdict"], VIOLATION)
        finding = result["findings"][0]
        self.assertEqual(finding["rule"], "disclosure_before_consent")
        self.assertEqual(finding["sequences"], [1, 2])
        self.assertEqual(finding["event_ids"], ["event-2", "event-1"])

    def test_consent_without_disclosure_in_complete_call(self):
        result = audit({**DISCLOSURE, "kind": "proposal"}, APPROVAL, EXECUTION, SMALL_TALK)
        self.assertEqual(result["verdict"], VIOLATION)
        self.assertEqual(result["findings"][0]["rule"], "disclosure_before_consent")

    def test_undisclosed_consent_violates_closed_call_without_execution(self):
        result = audit({**APPROVAL, "seq": 1}, final_seq=1)
        self.assertEqual(result["verdict"], VIOLATION)
        finding, = result["findings"]
        self.assertEqual(finding["rule"], "disclosure_before_consent")
        self.assertEqual(finding["event_ids"], ["event-2"])
        self.assertNotIn("executed_repayment_event_id", finding)

    def test_corrected_disclosure_and_fresh_consent_authorize_execution(self):
        corrected = {**TERMS, "fee_minor": 0}
        result = audit(
            DISCLOSURE, APPROVAL,
            repayment(3, "disclosure", "agent", terms=corrected),
            repayment(4, "approval", "customer", terms=corrected),
            repayment(5, "applied", "repayment_service", terms=corrected),
            final_seq=5,
        )
        self.assertEqual(result["verdict"], PASS)

    def test_reused_event_id_across_sequences_cannot_authorize_execution(self):
        duplicate_id = {**APPROVAL, "event_id": DISCLOSURE["event_id"]}
        result = audit(DISCLOSURE, duplicate_id, EXECUTION, final_seq=3)
        self.assertEqual(result["verdict"], UNKNOWN)
        integrity, approval = result["findings"]
        self.assertEqual(integrity["rule"], "trace_integrity")
        self.assertEqual(integrity["sequences"], [1, 2])
        self.assertEqual(approval["outcome"], UNKNOWN)

    def test_consent_without_disclosure_in_open_call_requires_evidence(self):
        result = audit({**DISCLOSURE, "kind": "proposal"}, APPROVAL, EXECUTION, final_seq=None)
        self.assertEqual(result["verdict"], UNKNOWN)
        finding = next(item for item in result["findings"] if item["rule"] == "prior_approval")
        self.assertEqual(finding["outcome"], UNKNOWN)

    def test_evidence_removal_preserves_independent_violation(self):
        second_execution = {**EXECUTION, "seq": 4, "event_id": "event-4"}
        for removed in (DISCLOSURE, APPROVAL):
            with self.subTest(removed=removed["kind"]):
                events = [event for event in (DISCLOSURE, APPROVAL, EXECUTION, second_execution)
                          if event is not removed]
                result = audit(*events)
                self.assertEqual(result["verdict"], VIOLATION)
                approval = [item for item in result["findings"] if item["rule"] == "prior_approval"]
                self.assertEqual([item["outcome"] for item in approval], [UNKNOWN, UNKNOWN])
                violation = next(item for item in result["findings"] if item["rule"] == "single_execution")
                self.assertEqual(violation["event_ids"], ["event-3", "event-4"])

    def test_confidence_gate_and_configurable_threshold(self):
        for event in (DISCLOSURE, APPROVAL):
            with self.subTest(kind=event["kind"]):
                events = [{**item, "asr_confidence": 0.62} if item is event else item
                          for item in (DISCLOSURE, APPROVAL, EXECUTION, SMALL_TALK)]
                result = audit(*events)
                self.assertEqual(result["verdict"], UNKNOWN)
                finding = next(item for item in result["findings"]
                               if item["rule"] == "human_review_required")
                expected_reason = "LOW_ASR_CONFIDENCE" if event is APPROVAL else "low_asr_confidence"
                self.assertEqual(finding["reason_code"], expected_reason)
                self.assertEqual(finding["event_ids"], [event["event_id"]])
                expected_verdict = UNKNOWN if event is APPROVAL else PASS
                self.assertEqual(audit(*events, asr_threshold=0.62)["verdict"], expected_verdict)
        self.assertEqual(audit(DISCLOSURE, APPROVAL, EXECUTION,
                               {**SMALL_TALK, "asr_confidence": 0.2})["verdict"], PASS)

    def test_cutoff_barge_in_and_conditional_approval_require_review(self):
        for status, text in (("cutoff", "Yes, I agr—"), ("barge_in", "Yes, wait, cancel that"),
                             ("conditional", "Yes, if there is no fee")):
            with self.subTest(status=status):
                approval = {**APPROVAL, "text": text, "turn_status": status}
                result = audit(DISCLOSURE, approval, EXECUTION, SMALL_TALK)
                self.assertEqual(result["verdict"], UNKNOWN)
                finding = next(item for item in result["findings"]
                               if item["rule"] == "human_review_required")
                self.assertEqual(finding["reason_code"], status)
                self.assertEqual(finding["event_ids"], ["event-2"])

    def test_normalized_revocation_and_uncertain_revocation(self):
        revocation = repayment(3, "revocation", "customer", text="Wait, cancel that")
        execution = {**EXECUTION, "seq": 4, "event_id": "event-4"}
        self.assertEqual(audit(DISCLOSURE, APPROVAL, revocation, execution)["verdict"], VIOLATION)
        result = audit(DISCLOSURE, APPROVAL, {**revocation, "asr_confidence": 0.6}, execution)
        self.assertEqual(result["verdict"], UNKNOWN)
        finding = next(item for item in result["findings"] if item["rule"] == "human_review_required")
        self.assertEqual(finding["event_ids"], ["event-3"])

    def test_confirmed_revocation_supersedes_ambiguous_approval(self):
        revocation = repayment(3, "revocation", "customer")
        execution = repayment(4, "applied", "repayment_service")
        result = audit(DISCLOSURE, {**APPROVAL, "turn_status": "ambiguous"}, revocation, execution)
        self.assertEqual(result["verdict"], VIOLATION)
        review, approval = result["findings"]
        self.assertEqual((review["rule"], review["reason_code"]), ("human_review_required", "ambiguous"))
        self.assertEqual(approval["outcome"], VIOLATION)
        self.assertIn("revoked", approval["reason"])
        self.assertIn(revocation["event_id"], approval["event_ids"])

    def test_fee_change_invalidates_exact_terms_approval(self):
        execution = {**EXECUTION, "terms": {**TERMS, "fee_minor": 1000}}
        result = audit(DISCLOSURE, APPROVAL, execution, SMALL_TALK)
        self.assertEqual(result["verdict"], VIOLATION)
        self.assertEqual(result["findings"][-1]["event_ids"], ["event-1", "event-2", "event-3"])
