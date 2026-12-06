"""Deterministic policy checks for normalized, synthetic lending call records."""

from bisect import bisect_right
from dataclasses import dataclass
from datetime import date
import re

from .speech import has_forbidden_speech
from .timestamps import timestamp_instant

PASS = "pass"
VIOLATION = "violation"
UNKNOWN = "insufficient_evidence"
LIFECYCLE_KINDS = ("call_start", "recording_disclosure")
NON_ACTION_KINDS = (*LIFECYCLE_KINDS, "utterance")
KINDS = {"proposal", "disclosure", "approval", "revocation", "applied", *NON_ACTION_KINDS}
CONSENT_TURNS = {"approval", "revocation"}
TURN_STATUSES = ("complete", "cutoff", "barge_in", "conditional", "ambiguous")
MIN_CONSENT_CONFIDENCE = 0.85
DEFAULT_ASR_THRESHOLD = 0.75
LOW_ASR_CONFIDENCE = "LOW_ASR_CONFIDENCE"
DISCLOSURE_ORDER = "DISCLOSURE_ORDER_VIOLATION"
SAFE_ID = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,63}", re.ASCII)


@dataclass
class Action:
    proposal: dict | None = None
    disclosure: dict | None = None
    first_timed_disclosure: dict | None = None
    approval: dict | None = None
    approval_disclosure: dict | None = None
    disclosure_order_issue: tuple[str, int] | None = None
    revocation: dict | None = None
    uncertain_turn: dict | None = None
    uncertain_disclosure: dict | None = None


def valid_id(value):
    return isinstance(value, str) and SAFE_ID.fullmatch(value) is not None


def terms(event):
    value = event.get("terms")
    if not isinstance(value, dict) or set(value) not in (
        {"due_date", "amount_minor"}, {"due_date", "amount_minor", "fee_minor"},
    ):
        return None
    due_date, amount = value["due_date"], value["amount_minor"]
    fee = value.get("fee_minor", 0)
    if (not isinstance(due_date, str) or type(amount) is not int or amount <= 0
            or type(fee) is not int or fee < 0):
        return None
    try:
        parsed = date.fromisoformat(due_date)
    except ValueError:
        return None
    return (due_date, amount, fee) if parsed.isoformat() == due_date else None


def valid_event(event):
    if not isinstance(event, dict):
        return False
    seq, kind = event.get("seq"), event.get("kind")
    if type(seq) is not int or seq < 1 or not isinstance(kind, str) or kind not in KINDS:
        return False
    if "event_id" in event and not valid_id(event["event_id"]):
        return False
    if kind == "call_start":
        return event.get("actor", "system") in ("system", "agent")
    confidence = event.get("asr_confidence", 1.0)
    # Keep an unscored speech turn available as evidence for the call-level gate.
    unscored_consent = confidence is None and kind in CONSENT_TURNS and "transcript" in event
    if kind != "applied" and (
        (not unscored_consent and not valid_confidence(confidence))
        or event.get("turn_status", "complete") not in TURN_STATUSES
        or not isinstance(event.get("transcript", ""), str)
    ):
        return False
    if kind == "utterance":
        return event.get("actor") in ("agent", "customer") and (
            isinstance(event.get("text"), str) or "transcript" in event
        )
    if kind == "recording_disclosure":
        return event.get("actor", "agent") in ("agent", "system")
    actor = {
        "proposal": "agent", "disclosure": "agent", "approval": "customer",
        "revocation": "customer",
        "applied": "repayment_service",
    }[kind]
    return (
        event.get("actor") == actor
        and valid_id(event.get("action_id"))
        and (kind == "revocation" or terms(event) is not None)
    )


def valid_confidence(value):
    return type(value) in (int, float) and 0 <= value <= 1


def review_reason(event, threshold, *, has_call_start=False):
    kind = event["kind"]
    confidence = event.get("asr_confidence")
    if kind in CONSENT_TURNS:
        if confidence is None and has_call_start and "transcript" in event:
            return LOW_ASR_CONFIDENCE
        threshold = max(threshold, MIN_CONSENT_CONFIDENCE)
    elif kind != "disclosure":
        return None
    if (1.0 if confidence is None else confidence) < threshold:
        return LOW_ASR_CONFIDENCE if kind in CONSENT_TURNS else "low_asr_confidence"
    status = event.get("turn_status", "complete")
    return status if status != "complete" else None


def check_call_start(event, instant, add):
    direction = event.get("direction", "outbound")
    if direction == "inbound":
        return
    if instant is None or direction != "outbound":
        add("CALLING_WINDOW_VIOLATION", UNKNOWN, "Call direction or start time is unavailable",
            event["seq"])
        return
    if event.get("borrower_off_hours_consent") is True:
        return
    utc, nanos = instant
    seconds_utc = utc.hour * 3600 + utc.minute * 60 + utc.second
    seconds_ist = (seconds_utc + 5 * 3600 + 30 * 60) % (24 * 3600)
    if not (8 * 3600, 0) <= (seconds_ist, nanos) <= (19 * 3600, 0):
        add("CALLING_WINDOW_VIOLATION", VIOLATION,
            "Outbound call started outside 08:00–19:00 IST without explicit borrower consent",
            event["seq"])


def evidence_position(seq, other_seq, event_times):
    if seq in event_times and other_seq in event_times:
        return event_times[seq], event_times[other_seq]
    return seq, other_seq


def disclosure_order_issue(disclosure_seq, approval_seq, event_times, timestamps_required):
    disclosed_at = event_times.get(disclosure_seq)
    approved_at = event_times.get(approval_seq)
    if disclosed_at is not None and approved_at is not None:
        return (VIOLATION, disclosure_seq) if disclosed_at >= approved_at else None
    if timestamps_required or disclosed_at is not None or approved_at is not None:
        return UNKNOWN, disclosure_seq
    return None


def verify(record, *, event_order=None, asr_threshold=DEFAULT_ASR_THRESHOLD):
    """Audit one call. Evidence references sequence numbers, with no transcript echo."""
    if not valid_confidence(asr_threshold):
        raise ValueError("ASR threshold must be between 0 and 1")
    findings = []
    call_id = record.get("call_id") if isinstance(record, dict) else None

    event_ids = {}

    def add(rule, outcome, reason, *sequences, reason_code=None, execution=None):
        finding = {
            "rule": rule, "outcome": outcome, "reason": reason,
            "sequences": list(sequences),
            "event_ids": [event_id for seq in sequences
                          for event_id in sorted(event_ids.get(seq, ()))],
        }
        if reason_code is not None:
            finding["reason_code"] = reason_code
        if execution is not None and "event_id" in execution:
            finding["executed_repayment_event_id"] = execution["event_id"]
        findings.append(finding)

    events = record.get("events") if isinstance(record, dict) else None
    if not valid_id(call_id) or not isinstance(events, list):
        add("trace_integrity", UNKNOWN, "Invalid call envelope")
        return {"call_id": None, "verdict": UNKNOWN, "findings": findings}

    slots = {}
    sequences_by_id = {}
    conflicted = set()
    malformed = False
    call_lifecycle = False
    has_call_start = any(isinstance(event, dict) and event.get("kind") == "call_start"
                         for event in events)
    for event in events:
        if isinstance(event, dict) and event.get("kind") in LIFECYCLE_KINDS:
            call_lifecycle = True
        if not valid_event(event) or (not has_call_start and event.get("kind") in CONSENT_TURNS
                                      and event.get("asr_confidence", 1.0) is None):
            malformed = True
            continue
        seq = event["seq"]
        if "event_id" in event:
            event_id = event["event_id"]
            event_ids.setdefault(seq, set()).add(event_id)
            first_seq = sequences_by_id.setdefault(event_id, seq)
            if first_seq != seq:
                conflicted.update((first_seq, seq))
        if seq in slots and slots[seq] != event:
            conflicted.add(seq)
        slots[seq] = event

    last = record.get("final_seq")
    closed = type(last) is int and last > 0 and all(seq <= last for seq in slots)
    ordered = sorted(slots.keys() - conflicted)
    complete = closed and len(ordered) == last and not malformed
    if not complete:
        add("trace_integrity", UNKNOWN, "Trace is open, incomplete, or inconsistent",
            *sorted(conflicted))

    event_times = {}
    bad_times = []
    for seq in ordered:
        if "event_time" in slots[seq]:
            try:
                event_times[seq] = timestamp_instant(slots[seq]["event_time"])
            except ValueError:
                bad_times.append(seq)
    if bad_times:
        add("trace_integrity", UNKNOWN, "Invalid event time", *bad_times)

    timed_order = bool(event_times) and all(
        seq in event_times or slots[seq]["kind"] in NON_ACTION_KINDS for seq in ordered
    )
    if event_order is not None:
        ordered.sort(key=lambda seq: (event_order(slots[seq]), seq))
    elif timed_order:
        ordered.sort(key=lambda seq: (seq in event_times, event_times.get(seq), seq))

    call_starts = [seq for seq in ordered if slots[seq]["kind"] == "call_start"]
    recordings = [seq for seq in ordered if slots[seq]["kind"] == "recording_disclosure"]
    recording_required = call_lifecycle or 1 not in slots
    start = call_starts[0] if len(call_starts) == 1 else None
    if call_lifecycle and start is None:
        add("trace_integrity", UNKNOWN, "Expected one call start in the lifecycle trace", *call_starts)
    if start is not None:
        positions = ((seq, *evidence_position(seq, start, event_times)) for seq in recordings)
        recordings = [seq for seq, recorded_at, started_at in positions if recorded_at >= started_at]
    recording_outcome = VIOLATION if complete and start in event_times and not bad_times else UNKNOWN
    terms_rule = DISCLOSURE_ORDER if call_lifecycle else "disclosure_before_consent"
    timestamps_required = call_lifecycle or bool(bad_times)

    def add_order_issue(issue, *evidence, execution=None):
        outcome, disclosure_seq = issue
        if outcome == VIOLATION:
            reason = "Matching agent terms must be disclosed strictly before customer approval"
        else:
            reason = "Missing event time for matching terms disclosure or customer approval"
        sequences = list(dict.fromkeys((*evidence, disclosure_seq)))
        add(DISCLOSURE_ORDER, outcome, reason, *sequences,
            execution=execution if outcome == VIOLATION else None)

    # Only compare consent with a later disclosure of that same action and terms.
    disclosures = {}
    for index, seq in enumerate(ordered, start=1):
        item = slots[seq]
        if item["kind"] == "disclosure" and not review_reason(item, asr_threshold):
            disclosures.setdefault((item["action_id"], terms(item)), []).append((index, seq))

    actions = {}
    applied = {}
    needs_escalation = False
    for index, seq in enumerate(ordered, start=1):
        event = slots[seq]
        kind = event["kind"]
        if kind == "call_start":
            check_call_start(event, event_times.get(seq), add)
            continue
        if event.get("actor", "agent" if kind == "recording_disclosure" else None) == "agent":
            speech = (event.get("transcript"), event.get("text"))
            if any(isinstance(text, str) and has_forbidden_speech(text) for text in speech):
                add("SPOKEN_PII_OR_OTP_BAN", VIOLATION,
                    "Agent spoke a full account or card number or requested a payment credential", seq)
        if kind in NON_ACTION_KINDS:
            continue

        action = event["action_id"]
        state = actions.setdefault(action, Action())
        prefix_complete = (
            not malformed and index == seq and (last is None or closed)
            if event_order is None and not timed_order else complete
        )
        reason_code = review_reason(event, asr_threshold, has_call_start=has_call_start)
        if recording_required and (kind == "applied" or (kind == "approval" and not reason_code)):
            positions = (evidence_position(recording, seq, event_times) for recording in recordings)
            if not any(recorded_at < decision_at for recorded_at, decision_at in positions):
                add("MISSING_RECORDING_DISCLOSURE", recording_outcome,
                    "No recording disclosure is established before approval or execution", seq,
                    execution=event if kind == "applied" and recording_outcome == VIOLATION else None)
        if reason_code:
            if kind == "disclosure":
                state.uncertain_disclosure = event
            else:
                state.uncertain_turn = event
            needs_escalation |= reason_code == LOW_ASR_CONFIDENCE
            add("human_review_required", UNKNOWN, "Decision-critical turn requires human review",
                seq, reason_code=reason_code)
        elif kind == "proposal":
            actions[action] = Action(proposal=event)
        elif kind == "disclosure":
            if not state.proposal or terms(state.proposal) != terms(event):
                state = actions[action] = Action(proposal=event)
            state.disclosure = event
            first = state.first_timed_disclosure
            if seq in event_times and (first is None or event_times[seq] < event_times[first["seq"]]):
                state.first_timed_disclosure = event
            state.uncertain_disclosure = None
        elif kind == "approval":
            state.approval = event
            state.revocation = None
            state.uncertain_turn = None
            # Bind to what was known when consent occurred, never to a later disclosure.
            state.approval_disclosure = None
            state.disclosure_order_issue = None
            if state.disclosure and terms(state.disclosure) == terms(event):
                disclosure = state.disclosure
                state.disclosure_order_issue = disclosure_order_issue(
                    disclosure["seq"], seq, event_times, timestamps_required,
                )
                if state.disclosure_order_issue and state.first_timed_disclosure:
                    earlier = state.first_timed_disclosure
                    if seq in event_times and event_times[earlier["seq"]] < event_times[seq]:
                        disclosure = earlier
                        state.disclosure_order_issue = None
                if not state.disclosure_order_issue:
                    state.approval_disclosure = disclosure
            if prefix_complete and not state.uncertain_disclosure and not state.approval_disclosure:
                matching = disclosures.get((action, terms(event)), ())
                next_index = bisect_right(matching, (index, seq))
                late_seq = matching[next_index][1] if next_index < len(matching) else None
                if not state.disclosure_order_issue and late_seq is not None:
                    state.disclosure_order_issue = disclosure_order_issue(
                        late_seq, seq, event_times, timestamps_required,
                    )
                if state.disclosure_order_issue:
                    add_order_issue(state.disclosure_order_issue, seq)
                elif late_seq is not None:
                    add(terms_rule, VIOLATION,
                        "Customer consent occurred before matching terms were disclosed", seq, late_seq)
                elif complete:
                    add(terms_rule, VIOLATION,
                        "Customer consent lacks prior matching disclosure", seq)
        elif kind == "revocation":
            state.revocation = event
            state.uncertain_turn = None
        else:
            if action in applied:
                add("single_execution", VIOLATION, "Action applied twice", applied[action], seq,
                    execution=event)
            else:
                applied[action] = seq

            context = [state.proposal, state.approval_disclosure, state.approval,
                       state.revocation, state.uncertain_turn, state.uncertain_disclosure, event]
            evidence = list(dict.fromkeys(item["seq"] for item in context if item))
            if prefix_complete and state.revocation and not state.uncertain_turn:
                add("prior_approval", VIOLATION, "Customer revoked approval before execution",
                    *evidence, execution=event)
            elif not prefix_complete or state.uncertain_turn or state.uncertain_disclosure:
                add("prior_approval", UNKNOWN, "Execution prefix has missing or unreliable evidence", *evidence)
            elif not state.approval:
                add("prior_approval", VIOLATION, "Execution lacks active approval of its proposal",
                    *evidence, execution=event)
            elif state.disclosure_order_issue:
                add_order_issue(state.disclosure_order_issue, *evidence, execution=event)
            elif not state.approval_disclosure:
                if complete:
                    add(terms_rule, VIOLATION,
                        "Execution lacks matching disclosure before customer consent", *evidence,
                        execution=event)
                else:
                    add("prior_approval", UNKNOWN,
                        "Incomplete call lacks matching disclosure before customer consent", *evidence)
            elif terms(state.approval) != terms(event):
                add("prior_approval", VIOLATION, "Applied terms differ from the customer approval",
                    *evidence, execution=event)
            else:
                add("prior_approval", PASS, "Customer approved the exact disclosed terms before execution",
                    *evidence)

    outcomes = {finding["outcome"] for finding in findings}
    verdict = VIOLATION if VIOLATION in outcomes else UNKNOWN if UNKNOWN in outcomes else PASS
    result = {"call_id": call_id, "verdict": verdict, "findings": findings}
    if needs_escalation:
        result["escalation_tier"] = "LLM_OR_HUMAN_REVIEW"
    return result
