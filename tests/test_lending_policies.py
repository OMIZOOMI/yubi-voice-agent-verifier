from contextlib import closing
import json
import unittest

from src.replay import ReplayLog
from src.verifier import PASS, UNKNOWN, VIOLATION, verify


TERMS = {"amount_minor": 250000, "due_date": "2027-01-15", "fee_minor": 500}
WINDOW = "CALLING_WINDOW_VIOLATION"
RECORDING = "MISSING_RECORDING_DISCLOSURE"
ORDER = "DISCLOSURE_ORDER_VIOLATION"
SPEECH = "SPOKEN_PII_OR_OTP_BAN"


def event(seq, kind, actor, **fields):
    return {
        "seq": seq, "event_id": f"event-{seq}", "kind": kind, "actor": actor,
        "event_time": f"2027-01-02T05:00:{seq:02d}Z", **fields,
    }


def repayment(seq, kind, actor, **fields):
    return event(seq, kind, actor, **{"action_id": "repayment", "terms": TERMS, **fields})


def audit(*events, final_seq=5, **options):
    return verify({"call_id": "lending-call", "final_seq": final_seq, "events": list(events)}, **options)


def findings(result, rule):
    return [finding for finding in result["findings"] if finding["rule"] == rule]


class LendingPolicyTests(unittest.TestCase):
    def setUp(self):
        self.start = event(1, "call_start", "system", direction="outbound")
        self.recording = event(2, "recording_disclosure", "agent", transcript="This call is recorded.")
        self.disclosure = repayment(3, "disclosure", "agent")
        self.approval = repayment(4, "approval", "customer", transcript="Yes, please proceed.",
                                  asr_confidence=0.98)
        self.applied = repayment(5, "applied", "repayment_service")

    def test_customer_approval_confidence_floor_and_evidence(self):
        for confidence, expected in ((0, UNKNOWN), (0.849999, UNKNOWN), (0.85, PASS), (1.0, PASS)):
            with self.subTest(confidence=confidence):
                approval = {**self.approval, "asr_confidence": confidence}
                result = audit(self.start, self.recording, self.disclosure, approval, self.applied,
                               asr_threshold=0.5)
                self.assertEqual(result["verdict"], expected)
                if expected == UNKNOWN:
                    review, = findings(result, "human_review_required")
                    self.assertEqual(review["reason_code"], "LOW_ASR_CONFIDENCE")
                    self.assertEqual(review["event_ids"], [approval["event_id"]])
                    self.assertEqual(result["escalation_tier"], "LLM_OR_HUMAN_REVIEW")
                    self.assertEqual(findings(result, "prior_approval")[0]["outcome"], UNKNOWN)
                    self.assertNotIn(approval["transcript"], json.dumps(result))
                else:
                    self.assertNotIn("escalation_tier", result)

    def test_modern_speech_consent_requires_an_asr_score(self):
        revoked = repayment(5, "revocation", "customer", transcript="Cancel that.")
        for turn, events in (
            (self.approval, (self.start, self.recording, self.disclosure, self.approval, self.applied)),
            (revoked, (self.start, self.recording, self.disclosure, self.approval, revoked,
                       repayment(6, "applied", "repayment_service"))),
        ):
            for score in ({}, {"asr_confidence": None}):
                with self.subTest(kind=turn["kind"], score=score), closing(ReplayLog(":memory:")) as log:
                    unscored = {key: value for key, value in turn.items() if key != "asr_confidence"}
                    trace = [dict(unscored, **score) if item is turn else item for item in events]
                    log.ingest_snapshot("unscored", [
                        {**item, "ingestion_time": item["event_time"]} for item in trace
                    ], final_seq=len(trace))
                    decision, = log.decision_history("unscored")
                    self.assertEqual(decision["verdict"], UNKNOWN)
                    self.assertIn("LOW_ASR_CONFIDENCE", decision["reason_codes"])
                    self.assertEqual(decision["escalation_tier"], "LLM_OR_HUMAN_REVIEW")
                    self.assertIn(turn["event_id"], decision["evidence_event_ids"])

    def test_low_confidence_revocation_blocks_an_earlier_approval(self):
        revocation = repayment(5, "revocation", "customer", asr_confidence=0.84, transcript="Cancel that.")
        applied = repayment(6, "applied", "repayment_service")
        prefix = (self.start, self.recording, self.disclosure, self.approval)
        result = audit(*prefix, revocation, applied, final_seq=6)
        self.assertEqual(result["verdict"], UNKNOWN)
        review, = findings(result, "human_review_required")
        self.assertEqual((review["reason_code"], review["event_ids"]), ("LOW_ASR_CONFIDENCE", ["event-5"]))
        self.assertEqual(result["escalation_tier"], "LLM_OR_HUMAN_REVIEW")
        confirmed = audit(*prefix, {**revocation, "asr_confidence": 0.85}, applied, final_seq=6)
        self.assertEqual(confirmed["verdict"], VIOLATION)

    def test_invalid_speech_metadata_cannot_authorize_execution(self):
        for overrides in ({"asr_confidence": True}, {"asr_confidence": float("nan")},
                          {"asr_confidence": -0.01}, {"asr_confidence": 1.01}, {"transcript": []}):
            with self.subTest(overrides=overrides):
                result = audit(self.start, self.recording, self.disclosure,
                               {**self.approval, **overrides}, self.applied)
                self.assertEqual(result["verdict"], UNKNOWN)

    def test_window_uses_event_time_and_includes_exact_boundaries(self):
        for stamp, expected in (
            ("2027-01-02T02:29:59.999999999Z", VIOLATION),
            ("2027-01-02T02:30:00Z", PASS),
            ("2027-01-02T19:00:00+05:30", PASS),
            ("2027-01-02T13:30:00.000000001Z", VIOLATION),
            ("2027-01-02T23:00:00Z", VIOLATION),
        ):
            with self.subTest(stamp=stamp):
                start = {**self.start, "event_time": stamp, "ingestion_time": "2027-01-02T08:30:00Z"}
                result = audit(start, final_seq=1)
                self.assertEqual(result["verdict"], expected)
                if expected == VIOLATION:
                    self.assertEqual(findings(result, WINDOW)[0]["event_ids"], ["event-1"])

    def test_window_exception_requires_explicit_boolean_or_inbound_direction(self):
        start = {**self.start, "event_time": "2027-01-02T21:00:00+05:30"}
        for fields, expected in (
            ({}, VIOLATION), ({"borrower_off_hours_consent": False}, VIOLATION),
            ({"borrower_off_hours_consent": 1}, VIOLATION), ({"borrower_off_hours_consent": "true"}, VIOLATION),
            ({"borrower_off_hours_consent": True}, PASS), ({"direction": "inbound"}, PASS),
            ({"event_time": None}, UNKNOWN),
        ):
            with self.subTest(fields=fields):
                self.assertEqual(audit({**start, **fields}, final_seq=1)["verdict"], expected)

    def test_late_or_absent_recording_disclosure_violates_complete_trace(self):
        neutral = event(2, "utterance", "agent", transcript="Hello.")
        for recording in (
            neutral,
            {**self.recording, "event_time": self.approval["event_time"]},
            {**self.recording, "event_time": "2027-01-02T05:00:04.500Z"},
        ):
            with self.subTest(recording=recording):
                result = audit(self.start, recording, self.disclosure, self.approval, self.applied)
                self.assertEqual(result["verdict"], VIOLATION)
                missing = findings(result, RECORDING)
                self.assertEqual(missing[0]["event_ids"], ["event-4"])
                self.assertEqual(len(missing), 2 if recording is neutral else 1)

    def test_recording_disclosure_is_required_at_execution_without_approval(self):
        result = audit(self.start, repayment(2, "applied", "repayment_service"), final_seq=2)
        finding, = findings(result, RECORDING)
        self.assertEqual(finding["outcome"], VIOLATION)
        self.assertEqual(finding["executed_repayment_event_id"], "event-2")

    def test_incomplete_call_start_evidence_leaves_recording_inconclusive(self):
        for prefix in ((), (self.start,), ({**self.start, "event_time": None},)):
            with self.subTest(prefix=prefix):
                result = audit(*prefix, self.disclosure, self.approval, self.applied)
                self.assertEqual(result["verdict"], UNKNOWN)
                self.assertEqual([finding["outcome"] for finding in findings(result, RECORDING)],
                                 [UNKNOWN, UNKNOWN])

    def test_exact_terms_must_precede_approval_by_event_time(self):
        for stamp, expected in (
            ("2027-01-02T10:30:03.999999999+05:30", PASS),
            ("2027-01-02T10:30:04+05:30", VIOLATION),
            ("2027-01-02T05:00:04.000000001Z", VIOLATION),
            (None, UNKNOWN),
        ):
            with self.subTest(stamp=stamp):
                disclosure = {**self.disclosure, "event_time": stamp}
                result = audit(self.approval, self.start, self.applied, disclosure, self.recording)
                self.assertEqual(result["verdict"], expected)
                if expected != PASS:
                    finding = findings(result, ORDER)[0]
                    self.assertEqual(finding["outcome"], expected)
                    self.assertEqual(finding["event_ids"], ["event-4", "event-3"])

    def test_terms_in_collector_order_can_arrive_before_earlier_disclosure(self):
        approval = repayment(3, "approval", "customer", event_time="2027-01-02T05:00:04Z")
        disclosure = repayment(4, "disclosure", "agent", event_time="2027-01-02T05:00:03Z")
        recording = {key: value for key, value in self.recording.items() if key != "event_time"}
        result = audit(self.start, recording, approval, disclosure, self.applied)
        self.assertEqual(result["verdict"], PASS)

    def test_repeated_terms_at_approval_time_preserve_an_earlier_disclosure(self):
        repeated = repayment(4, "disclosure", "agent", event_time="2027-01-02T05:00:05Z")
        approval = repayment(5, "approval", "customer")
        applied = repayment(6, "applied", "repayment_service")
        result = audit(self.start, self.recording, self.disclosure, repeated, approval, applied, final_seq=6)
        self.assertEqual(result["verdict"], PASS)
        self.assertIn("event-3", findings(result, "prior_approval")[0]["event_ids"])

    def test_timestamped_disclosure_has_to_match_all_terms(self):
        for field, value in (("amount_minor", 100), ("fee_minor", 0), ("due_date", "2027-01-16")):
            with self.subTest(field=field):
                disclosure = {**self.disclosure, "terms": {**TERMS, field: value}}
                result = audit(self.start, self.recording, disclosure, self.approval, self.applied)
                self.assertEqual(result["verdict"], VIOLATION)
                self.assertEqual(findings(result, ORDER)[0]["event_ids"], ["event-4"])

    def test_spoken_number_patterns_in_agent_events_are_redacted(self):
        for transcript in (
            "Account number 1234-5678-9012",
            "Card number FOUR two one nine, zero six seven eight, one two three four, five six seven eight",
            "Account number 4219 oh six seven eight 1234",
        ):
            with self.subTest(transcript=transcript):
                disclosure = {**self.disclosure, "transcript": transcript}
                result = audit(self.start, self.recording, disclosure, self.approval, self.applied)
                self.assertEqual(result["verdict"], VIOLATION)
                self.assertEqual(findings(result, SPEECH)[0]["event_ids"], ["event-3"])
                self.assertNotIn(transcript, json.dumps(result))

    def test_agent_credential_requests_and_safe_speech(self):
        for transcript in (
            "Please tell me your OTP.", "CVV, please.", "What is your UPI PIN?",
            "Could I have the one-time passcode?", "I won't ask for a PIN, but please send your O T P.",
        ):
            with self.subTest(transcript=transcript):
                result = audit(event(1, "utterance", "agent", transcript=transcript), final_seq=1)
                self.assertEqual(result["verdict"], VIOLATION)
                self.assertEqual(findings(result, SPEECH)[0]["event_ids"], ["event-1"])
        for transcript in (
            "Please do not share your OTP, CVV or UPI PIN.", "We will never ask for your CVV.",
            "Please confirm your name, and remember to never share your OTP.",
            "Did you receive an OTP?", "Account ending in four two one nine.",
            "Pay 2,500 by 2027-01-15.", "Reference 1234 5678 9012 3456 7890.",
        ):
            with self.subTest(transcript=transcript):
                self.assertEqual(audit(event(1, "utterance", "agent", transcript=transcript),
                                       final_seq=1)["verdict"], PASS)
        customer = event(1, "utterance", "customer", transcript="My card is 4219 0678 1234 5678.")
        self.assertEqual(audit(customer, final_seq=1)["verdict"], PASS)

    def test_hard_violations_win_over_low_confidence(self):
        start = {**self.start, "event_time": "2027-01-02T02:00:00Z"}
        approval = {**self.approval, "asr_confidence": 0.8}
        agent = event(6, "utterance", "agent", transcript="Read your CVV to me.")
        result = audit(start, self.recording, self.disclosure, approval, self.applied, agent, final_seq=6)
        self.assertEqual(result["verdict"], VIOLATION)
        for rule in (WINDOW, SPEECH):
            self.assertEqual(findings(result, rule)[0]["outcome"], VIOLATION)
        self.assertEqual(findings(result, "human_review_required")[0]["outcome"], UNKNOWN)
        self.assertEqual(result["escalation_tier"], "LLM_OR_HUMAN_REVIEW")

    def test_replay_persists_the_review_tier_after_late_call_start_evidence(self):
        approval = {**self.approval, "asr_confidence": 0.8}
        with closing(ReplayLog(":memory:")) as log:
            for item in (self.applied, approval, self.disclosure, self.recording, self.start):
                log.ingest("lending-call", {**item, "ingestion_time": "2027-01-02T23:00:00Z"}, final_seq=5)
            decision = log.history("lending-call")[-1]["decision"]
        self.assertEqual(decision["verdict"], UNKNOWN)
        self.assertEqual(decision["escalation_tier"], "LLM_OR_HUMAN_REVIEW")
        self.assertEqual(decision["evidence"],
                         audit(self.start, self.recording, self.disclosure, approval, self.applied)["findings"])
