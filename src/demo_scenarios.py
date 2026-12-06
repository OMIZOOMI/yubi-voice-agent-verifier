"""Deterministic replay fixtures shared by backend consumers."""

from typing import TypedDict


class DemoScenario(TypedDict):
    call_id: str
    final_seq: int
    initial_events: list[dict]
    late_events: dict[str, dict]


SCENARIO_IDS = ("dual-clock", "low-asr", "calling-window", "otp-pii")


def _event(seq, kind, actor, *, received=None, occurred=None, **fields):
    return {
        "seq": seq,
        "event_id": f"event-{seq}",
        "kind": kind,
        "actor": actor,
        "event_time": occurred or f"2027-01-04T05:00:{seq:02}Z",
        "ingestion_time": received or f"2027-01-04T08:30:{seq:02}Z",
        **fields,
    }


def load_scenario(scenario_id: str) -> DemoScenario:
    """Return fresh events for one initial evaluation and its optional late receipts."""
    call_id = f"demo-{scenario_id}"
    terms = {"amount_minor": 250000, "due_date": "2027-01-15", "fee_minor": 0}
    action = {"action_id": "repayment", "terms": terms}
    disclosure = _event(1, "disclosure", "agent", **action)
    approval = _event(2, "approval", "customer", transcript="Yes, apply ₹2,500.", **action)

    if scenario_id == "dual-clock":
        execution = _event(4, "applied", "repayment_service", **action)
        late_receipt = "2027-01-04T08:31:00Z"
        return DemoScenario(call_id=call_id, final_seq=4, initial_events=[disclosure, approval, execution],
                            late_events={
                                "revocation": _event(3, "revocation", "customer", received=late_receipt,
                                                     action_id="repayment", transcript="Actually, cancel that."),
                                "filler": _event(3, "utterance", "agent", received=late_receipt,
                                                 transcript="One moment while I update that."),
                            })
    if scenario_id == "low-asr":
        execution = _event(3, "applied", "repayment_service", **action)
        events = [disclosure, {**approval, "asr_confidence": 0.72}, execution]
    elif scenario_id == "calling-window":
        events = [_event(1, "call_start", "system", direction="outbound",
                         occurred="2027-01-04T19:15:00+05:30", received="2027-01-04T13:46:00Z")]
    elif scenario_id == "otp-pii":
        events = [_event(1, "utterance", "agent", transcript=(
            "Your card number is four two one nine zero six seven eight one two three four five six seven eight. "
            "Please tell me your OTP."
        ))]
    else:
        raise ValueError(f"Unknown demo scenario {scenario_id}")
    return DemoScenario(call_id=call_id, final_seq=len(events), initial_events=events, late_events={})
