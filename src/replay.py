"""Durable, append-only decisions for incrementally delivered call events."""

import json
import sqlite3
from typing import NamedTuple, TypedDict

from .timestamps import NANOSECONDS, timestamp_instant, utc_timestamp
from .verifier import DEFAULT_ASR_THRESHOLD, PASS, VIOLATION, valid_confidence, valid_event, valid_id, verify


class RemediationAlert(TypedDict):
    severity: str
    rule: str
    call_id: str
    executed_repayment_event_id: str
    triggering_event_id: str
    previous_verdict: str | None
    new_verdict: str
    recommended_action: str


class DecisionRecord(TypedDict):
    decision_id: str
    call_id: str
    version: int
    verdict: str
    reason_codes: list[str]
    evidence_event_ids: list[str]
    escalation_tier: str | None
    supersedes_decision_id: str | None
    triggered_by_event_id: str
    remediation_action: str | None
    decided_at_ingestion_time: str


SCHEMA = """
CREATE TABLE IF NOT EXISTS decision_records (
    call_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY (call_id, version)
);

CREATE TABLE IF NOT EXISTS deliveries (
    position INTEGER PRIMARY KEY,
    call_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    event TEXT NOT NULL,
    final_seq INTEGER,
    decision TEXT,
    alerts TEXT NOT NULL,
    UNIQUE (call_id, event_id)
);
CREATE INDEX IF NOT EXISTS deliveries_by_call ON deliveries (call_id, position);

CREATE TABLE IF NOT EXISTS closure_advances (
    call_id TEXT NOT NULL,
    final_seq INTEGER NOT NULL,
    after_delivery_position INTEGER NOT NULL,
    event_id TEXT NOT NULL,
    ingestion_time TEXT NOT NULL,
    decision TEXT,
    alerts TEXT NOT NULL,
    PRIMARY KEY (call_id, final_seq)
);

-- A retry advances closure after the last accepted delivery without duplicating an event.
CREATE VIEW IF NOT EXISTS replay_steps AS
SELECT call_id, position, 0 AS revision, event, final_seq, decision, alerts FROM deliveries
UNION ALL
SELECT call_id, after_delivery_position, final_seq, NULL, final_seq, decision, alerts
FROM closure_advances;

CREATE TABLE IF NOT EXISTS integrity_conflicts (
    position INTEGER PRIMARY KEY,
    call_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    accepted_delivery_position INTEGER NOT NULL,
    incoming_event TEXT NOT NULL,
    incoming_final_seq TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS integrity_conflicts_by_call ON integrity_conflicts (call_id, position);

CREATE TABLE IF NOT EXISTS remediation_alert_keys (
    call_id TEXT NOT NULL,
    executed_repayment_event_id TEXT NOT NULL,
    rule TEXT NOT NULL,
    PRIMARY KEY (call_id, executed_repayment_event_id, rule)
);
"""

HISTORY_KEYS = {
    "decision_records": (("call_id", "version"),),
    "deliveries": (("position",), ("call_id", "event_id")),
    "closure_advances": (("call_id", "final_seq"),),
    "integrity_conflicts": (("position",),),
    "remediation_alert_keys": (("call_id", "executed_repayment_event_id", "rule"),),
}

EXECUTION_RULES = {"prior_approval", "single_execution", "disclosure_before_consent"}
REVERSAL_ALERT = "REMEDIATION_REQUIRED: REVERSAL_ALERT"


class ReplayState(NamedTuple):
    """Inputs for the next evaluation of one call on a single writer."""

    events: list
    closure: int
    previous: dict | None
    last_position: int


class ReplayLog:
    """Store each event and its resulting decision and alerts in one transaction."""

    def __init__(self, path, *, asr_threshold=DEFAULT_ASR_THRESHOLD):
        if not valid_confidence(asr_threshold):
            raise ValueError("ASR threshold must be between 0 and 1")
        self.asr_threshold = asr_threshold
        self.connection = sqlite3.connect(path)
        try:
            with self.connection:
                self.connection.executescript("BEGIN IMMEDIATE;\n" + SCHEMA)
                self._protect_history()
                version, = self.connection.execute("PRAGMA user_version").fetchone()
                if version == 0:
                    self._backfill_alert_keys()
                if version < 2:
                    self._backfill_decision_records()
                    self.connection.execute("PRAGMA user_version = 2")
        except BaseException:
            self.close()
            raise

    def close(self):
        self.connection.close()

    def _protect_history(self):
        reject = "BEGIN SELECT RAISE(ABORT, 'Call history is append-only'); END"
        for table, keys in HISTORY_KEYS.items():
            for operation in ("UPDATE", "DELETE"):
                self.connection.execute(
                    f"CREATE TRIGGER IF NOT EXISTS {table}_no_{operation.lower()} "
                    f"BEFORE {operation} ON {table} {reject}"
                )
            # SQLite can skip the implicit DELETE trigger for a REPLACE.
            collision = " OR ".join(
                "(" + " AND ".join(f"{column} = NEW.{column}" for column in key) + ")"
                for key in keys
            )
            self.connection.execute(
                f"CREATE TRIGGER IF NOT EXISTS {table}_no_replace BEFORE INSERT ON {table} "
                f"WHEN EXISTS (SELECT 1 FROM {table} WHERE {collision}) {reject}"
            )

    def ingest(self, call_id, event, final_seq=None):
        result, _ = self._ingest_with_state(call_id, event, final_seq)
        return result

    def _ingest_with_state(self, call_id, event, final_seq, state=None):
        """The private benchmark writer can reuse the state of its last committed receipt."""
        if not valid_id(call_id) or not isinstance(event, dict) or not valid_id(event.get("event_id")):
            raise ValueError("Invalid call or event")
        event_id = event["event_id"]
        normalized, invalid_timestamp = normalize_delivery(event)

        with self.connection:
            self.connection.execute("BEGIN IMMEDIATE")
            accepted = self.connection.execute(
                "SELECT position, event FROM deliveries WHERE call_id = ? AND event_id = ?",
                (call_id, event_id),
            ).fetchone()
            if accepted:
                position, payload = accepted
                original = dict(json.loads(payload), ingestion_time=normalized.get("ingestion_time"))
                incoming = dict(normalized, ingestion_time=normalized.get("ingestion_time"))
                if json.dumps(original, sort_keys=True) != json.dumps(incoming, sort_keys=True):
                    self.connection.execute(
                        "INSERT INTO integrity_conflicts "
                        "(call_id, event_id, accepted_delivery_position, incoming_event, incoming_final_seq) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (call_id, event_id, position, json.dumps(event), json.dumps(final_seq)),
                    )
                else:
                    return self._ingest(call_id, normalized, final_seq, True, invalid_timestamp, state)
            else:
                return self._ingest(call_id, normalized, final_seq, False, invalid_timestamp, state)
        # Report rejection after committing the conflict, leaving the accepted history intact.
        raise ValueError("Event ID reused with different content")

    def ingest_snapshot(self, call_id, events, final_seq=None):
        """Atomically accept and evaluate the first batch of receipts for a call."""
        if not valid_id(call_id):
            raise ValueError("Invalid call ID")
        snapshot = []
        seen = set()
        for event in events:
            if not valid_event(event) or not valid_id(event.get("event_id")):
                raise ValueError("Invalid snapshot event")
            if event["event_id"] in seen:
                raise ValueError("Duplicate snapshot event ID")
            seen.add(event["event_id"])
            normalized, invalid_timestamp = normalize_delivery(event)
            if invalid_timestamp is not None:
                raise invalid_timestamp
            if final_seq is not None and (type(final_seq) is not int or final_seq < event["seq"]):
                raise ValueError("Invalid final sequence")
            snapshot.append(normalized)
        if not snapshot:
            raise ValueError("Snapshot must contain at least one event")

        with self.connection:
            self.connection.execute("BEGIN IMMEDIATE")
            if self.connection.execute("SELECT 1 FROM deliveries WHERE call_id = ?", (call_id,)).fetchone():
                raise ValueError("Call already has deliveries")
            self.connection.executemany(
                "INSERT INTO deliveries (call_id, event_id, event, alerts) VALUES (?, ?, ?, '[]')",
                ((call_id, event["event_id"], json.dumps(event)) for event in snapshot[:-1]),
            )
            result, _ = self._ingest(call_id, snapshot[-1], final_seq, False, None)
            return result

    def _read_state(self, call_id):
        events = []
        previous = None
        last_seq = 0
        last_position = 0
        for last_position, payload, closure, decision in self.connection.execute(
            "SELECT position, event, final_seq, decision FROM replay_steps "
            "WHERE call_id = ? ORDER BY position, revision",
            (call_id,),
        ):
            if payload is not None:
                events.append(json.loads(payload))
            last_seq = max(last_seq, closure or 0)
            if decision is not None:
                previous = json.loads(decision)
        return ReplayState(events, last_seq, previous, last_position)

    def _ingest(self, call_id, event, final_seq, duplicate, invalid_timestamp, state=None):
        if not valid_event(event):
            raise ValueError("Invalid call or event")
        if invalid_timestamp is not None:
            raise invalid_timestamp
        if final_seq is not None and (type(final_seq) is not int or final_seq < event["seq"]):
            raise ValueError("Invalid final sequence")

        if state is None:
            state = self._read_state(call_id)
        events, last_seq, previous, last_position = state
        closure = max(last_seq, final_seq or 0)
        if duplicate and closure == last_seq:
            return {"decision": None, "alerts": []}, state
        late_after_execution = (
            not duplicate and any(item["kind"] == "applied" for item in events)
            and any((event["event_time"], event["seq"]) < (item["event_time"], item["seq"]) for item in events)
        )
        if not duplicate:
            events = [*events, event]

        result = verify(
            {"call_id": call_id, "final_seq": closure or None, "events": events},
            event_order=lambda item: item["event_time"],
            asr_threshold=self.asr_threshold,
        )
        evaluation = make_decision(event, result, previous)
        decision = evaluation
        if previous and evaluation["verdict"] == previous["verdict"] and evaluation["evidence"] == previous["evidence"]:
            decision = None
        prior_record = self.connection.execute(
            "SELECT version, record FROM decision_records WHERE call_id = ? ORDER BY version DESC LIMIT 1",
            (call_id,),
        ).fetchone()
        version = prior_record[0] + 1 if prior_record else 1
        remediation = (
            late_after_execution and prior_record and json.loads(prior_record[1])["verdict"] != VIOLATION
            and result["verdict"] == VIOLATION
        )
        self._append_record(make_record(evaluation, version, remediation=REVERSAL_ALERT if remediation else None))
        alerts = self._remediation_alerts(call_id, decision)
        decision_json = json.dumps(decision) if decision is not None else None
        if duplicate:
            self.connection.execute(
                "INSERT INTO closure_advances "
                "(call_id, final_seq, after_delivery_position, event_id, ingestion_time, decision, alerts) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (call_id, closure, last_position, event["event_id"], event["ingestion_time"],
                 decision_json, json.dumps(alerts)),
            )
        else:
            cursor = self.connection.execute(
                "INSERT INTO deliveries (call_id, event_id, event, final_seq, decision, alerts) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (call_id, event["event_id"], json.dumps(event), closure or None,
                 decision_json, json.dumps(alerts)),
            )
            last_position = cursor.lastrowid
        return {"decision": decision, "alerts": alerts}, ReplayState(
            events, closure, decision or previous, last_position,
        )

    def _append_record(self, record: DecisionRecord):
        self.connection.execute(
            "INSERT INTO decision_records (call_id, version, record) VALUES (?, ?, ?)",
            (record["call_id"], record["version"], json.dumps(record)),
        )

    def _backfill_decision_records(self):
        for payload, in self.connection.execute(
            "SELECT decision FROM replay_steps WHERE decision IS NOT NULL ORDER BY call_id, position, revision"
        ):
            decision = json.loads(payload)
            self._append_record(make_record(decision, decision["version"]))

    def decision_history(self, call_id) -> list[DecisionRecord]:
        """Return the immutable ledger record for each evaluation in version order."""
        return [json.loads(payload) for payload, in self.connection.execute(
            "SELECT record FROM decision_records WHERE call_id = ? ORDER BY version", (call_id,)
        )]

    def integrity_conflicts(self, call_id):
        """Return rejected payloads and the positions of the accepted deliveries."""
        return [
            {"call_id": call_id, "event_id": event_id, "accepted_delivery_position": accepted,
             "incoming_event": json.loads(event), "incoming_final_seq": json.loads(closure)}
            for event_id, accepted, event, closure in self.connection.execute(
                "SELECT event_id, accepted_delivery_position, incoming_event, incoming_final_seq "
                "FROM integrity_conflicts WHERE call_id = ? ORDER BY position",
                (call_id,),
            )
        ]

    def _reserve_alert(self, call_id, event_id, rule):
        inserted = self.connection.execute(
            "INSERT INTO remediation_alert_keys SELECT ?1, ?2, ?3 "
            "WHERE NOT EXISTS (SELECT 1 FROM remediation_alert_keys "
            "WHERE call_id = ?1 AND executed_repayment_event_id = ?2 AND rule = ?3)",
            (call_id, event_id, rule),
        )
        return inserted.rowcount == 1

    def _backfill_alert_keys(self):
        for call_id, payload, alerts in self.connection.execute(
            "SELECT call_id, decision, alerts FROM deliveries WHERE alerts != '[]'"
        ):
            alerted = {alert["executed_repayment_event_id"] for alert in json.loads(alerts)}
            for finding in json.loads(payload)["evidence"]:
                # Legacy execution findings put the execution last in the evidence.
                if (finding["outcome"] == VIOLATION and finding["rule"] in EXECUTION_RULES
                        and finding["event_ids"] and finding["event_ids"][-1] in alerted):
                    self._reserve_alert(call_id, finding["event_ids"][-1], finding["rule"])

    def _remediation_alerts(self, call_id, decision) -> list[RemediationAlert]:
        if decision is None:
            return []
        alerts = []
        for finding in decision["evidence"]:
            event_id = finding.get("executed_repayment_event_id")
            rule = finding["rule"]
            if finding["outcome"] == VIOLATION and event_id and self._reserve_alert(call_id, event_id, rule):
                alerts.append(RemediationAlert(
                    severity="high",
                    rule=rule,
                    call_id=call_id,
                    executed_repayment_event_id=event_id,
                    triggering_event_id=decision["triggering_event_id"],
                    previous_verdict=decision["previous_verdict"],
                    new_verdict=VIOLATION,
                    recommended_action="Review the executed change and determine whether to reverse it",
                ))
        return alerts

    def history(self, call_id):
        """Return decisions in append order, each accompanied by its alerts."""
        return [
            {"decision": json.loads(decision), "alerts": json.loads(alerts)}
            for decision, alerts in self.connection.execute(
                "SELECT decision, alerts FROM replay_steps "
                "WHERE call_id = ? AND decision IS NOT NULL ORDER BY position, revision",
                (call_id,),
            )
        ]


def normalize_delivery(event):
    normalized = event.copy()
    invalid_timestamp = None
    for field in ("event_time", "ingestion_time"):
        try:
            normalized[field] = utc_timestamp(event.get(field))
        except ValueError as error:
            invalid_timestamp = error
    return normalized, invalid_timestamp


def make_record(evaluation, version, *, remediation=None):
    call_id = evaluation["call_id"]
    evidence = evaluation["evidence"]
    return DecisionRecord(
        decision_id=f"{call_id}:{version}", call_id=call_id, version=version, verdict=evaluation["verdict"],
        reason_codes=list(dict.fromkeys(
            finding.get("reason_code", finding["rule"]) for finding in evidence if finding["outcome"] != PASS
        )),
        evidence_event_ids=list(dict.fromkeys(event_id for finding in evidence for event_id in finding["event_ids"])),
        escalation_tier=evaluation.get("escalation_tier"),
        supersedes_decision_id=f"{call_id}:{version - 1}" if version > 1 else None,
        triggered_by_event_id=evaluation["triggering_event_id"], remediation_action=remediation,
        decided_at_ingestion_time=evaluation["ingestion_time"],
    )


def make_decision(event, result, previous):
    evidence = result["findings"]
    previous_verdict = previous["verdict"] if previous else None
    verdict = result["verdict"]
    prior_version = previous["version"] if previous else None
    reasons = list(dict.fromkeys(
        finding["reason"] for finding in evidence if finding["outcome"] == verdict
    ))
    decision = {
        "call_id": result["call_id"],
        "version": prior_version + 1 if prior_version else 1,
        "supersedes_version": prior_version,
        "verdict": verdict,
        "previous_verdict": previous_verdict,
        "triggering_event_id": event["event_id"],
        "event_time": event["event_time"],
        "ingestion_time": event["ingestion_time"],
        "evidence": evidence,
        "reason": "; ".join(reasons) or "Complete trace passed the evaluated policies",
    }
    if "escalation_tier" in result:
        decision["escalation_tier"] = result["escalation_tier"]
    return decision


