"""Bounded JSONL replay benchmark with a SQLite WAL ledger."""

from collections import OrderedDict
from contextlib import closing
from dataclasses import dataclass
from datetime import timedelta
import json
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from .benchmark import ORIGIN, peak_rss_bytes, repayment_terms, write_jsonl
from .replay import REVERSAL_ALERT, ReplayLog, ReplayState
from .timestamps import NANOSECONDS, timestamp_instant
from .verifier import PASS, UNKNOWN, VIOLATION


# One wave has 100 calls. Four never close and five receive a packet a wave later.
MIX = {
    "clean": 55, "amount": 6, "order": 5, "revoked": 5, "window": 4, "otp": 4,
    "low_approval": 3, "low_revocation": 2, "missing_recording": 3, "double_execution": 2,
    "otp_low_approval": 2, "open": 4, "late_approval": 2, "late_revocation": 2, "extension": 1,
}


def synthetic_call(number, scenario, start, rng):
    """Return a call's receipts in collector order, plus any delayed receipt."""
    if scenario == "window":
        start = start.replace(hour=1, minute=0)  # 06:30 IST
    action = {"action_id": "repayment-change", "terms": repayment_terms(start, rng)}
    rows = []

    def add(kind, actor, seconds, **fields):
        seq = len(rows) + 1
        row = {"call_id": f"call-{number}", "event": {
            "seq": seq, "event_id": f"event-{seq}", "event_time": (start + timedelta(seconds=seconds)).isoformat(),
            "kind": kind, "actor": actor, **fields,
        }}
        rows.append(row)
        return row

    add("call_start", "system", 0, direction="outbound")
    if scenario == "missing_recording":
        add("utterance", "agent", 3, transcript="Hello.")
    else:
        add("recording_disclosure", "agent", 3, transcript="This call is recorded.")
    speech = {"transcript": "Please tell me your OTP."} if scenario in ("otp", "otp_low_approval") else {}
    add("disclosure", "agent", 15 if scenario == "order" else 8, **action, **speech)
    confidence = rng.uniform(0.45, 0.80) if scenario in ("low_approval", "otp_low_approval") else 0.98
    approval = add("approval", "customer", 12, **action, asr_confidence=confidence)
    delayed = None
    if scenario in ("revoked", "low_revocation", "late_revocation"):
        revocation = add("revocation", "customer", 16, action_id=action["action_id"],
                         asr_confidence=0.65 if scenario == "low_revocation" else 0.99)
        if scenario == "late_revocation":
            delayed = revocation
    applied = action
    if scenario == "amount":
        applied = {**action, "terms": {**action["terms"], "amount_minor": action["terms"]["amount_minor"] + 500}}
    add("applied", "repayment_service", 20, **applied)
    if scenario == "double_execution":
        add("applied", "repayment_service", 22, **applied)
    if scenario != "open":
        rows[-1]["final_seq"] = len(rows)
    if scenario == "extension":
        delayed = add("revocation", "customer", 16, action_id=action["action_id"])
        delayed["final_seq"] = len(rows)
    if scenario in ("open", "late_approval"):
        rows.remove(approval)
        if scenario == "late_approval":
            return rows, approval
    if delayed:
        rows.remove(delayed)
    return rows, delayed


def generate_stream(calls, seed):
    rng = Random(seed)
    scenarios = [name for name, count in MIX.items() for _ in range(count)]
    delayed = []

    def deliver(rows, received):
        for row in rows:
            copies = rng.randint(2, 4) if rng.random() < 0.04 else 1
            for _ in range(copies):
                received += timedelta(milliseconds=1)
                yield {**row, "event": {**row["event"], "ingestion_time": received.isoformat()}}
        return received

    for first in range(0, calls, len(scenarios)):
        day, slot = divmod(first // len(scenarios), 300)
        start = ORIGIN + timedelta(days=day, minutes=2 * slot)
        received = start + timedelta(seconds=40)
        rng.shuffle(scenarios)
        active, next_delayed = [], []
        for offset, scenario in enumerate(scenarios[:calls - first]):
            rows, late = synthetic_call(first + offset + 1, scenario, start, rng)
            if rng.random() < 0.35:
                rng.shuffle(rows)
            active.append(rows)
            if late:
                next_delayed.append(late)
        for index in range(max(map(len, active))):
            wave = [rows[index] for rows in active if index < len(rows)]
            if index == 1:
                wave.extend(delayed)
            rng.shuffle(wave)
            received = yield from deliver(wave, received)
        delayed = next_delayed
    if delayed:
        yield from deliver(delayed, received + timedelta(minutes=2))


@dataclass
class ActiveCall:
    state: ReplayState
    evaluation_ns: int
    last_active: int


class WatermarkReplay:
    """Exclusive benchmark writer. Publish each decision before caching its replay state."""

    def __init__(self, log, *, max_active=128, ttl_seconds=60):
        if min(max_active, ttl_seconds) < 1:
            raise ValueError("Buffer limits must be positive")
        self.log = log
        self.db = log.connection
        mode, = self.db.execute("PRAGMA journal_mode=WAL").fetchone()
        if mode != "wal":
            raise RuntimeError("The streaming benchmark requires a file-backed WAL database")
        self.db.execute("PRAGMA temp_store=FILE")
        self.db.execute("""CREATE TABLE bench_calls (
            call_id TEXT PRIMARY KEY, evaluation_ns INTEGER NOT NULL, checkpoint TEXT
        )""")
        self.active = OrderedDict()
        self.max_active = max_active
        self.ttl_ns = ttl_seconds * NANOSECONDS
        self.high_water = None
        self.peak_active = self.evictions = self.rehydrations = self.spill_rehydrations = 0

    def _save(self, call_id, elapsed, checkpoint):
        with self.db:
            self.db.execute("""INSERT INTO bench_calls VALUES (?, ?, ?)
                ON CONFLICT(call_id) DO UPDATE SET evaluation_ns = excluded.evaluation_ns,
                                                    checkpoint = excluded.checkpoint
            """, (call_id, elapsed, checkpoint))

    def _spill_oldest(self):
        call_id = next(iter(self.active))
        call = self.active[call_id]
        self._save(call_id, call.evaluation_ns, json.dumps(call.state._asdict()))
        del self.active[call_id]

    def ingest(self, delivery):
        call_id = delivery["call_id"]
        second, fraction = timestamp_instant(delivery["event"]["ingestion_time"])
        received = int(second.timestamp()) * NANOSECONDS + fraction
        self.high_water = received if self.high_water is None else max(self.high_water, received)
        cutoff = self.high_water - self.ttl_ns
        while self.active and next(iter(self.active.values())).last_active <= cutoff:
            self._spill_oldest()
            self.evictions += 1

        started = perf_counter_ns()
        call = self.active.get(call_id)
        cold_row = None
        checkpoint = None
        if call is None:
            cold_row = self.db.execute(
                "SELECT evaluation_ns, checkpoint FROM bench_calls WHERE call_id = ?", (call_id,)
            ).fetchone()
            elapsed, checkpoint = cold_row or (0, None)
            # A closure extension to a finalized call reloads the immutable ledger.
            state = ReplayState(**json.loads(checkpoint)) if checkpoint else None
        else:
            elapsed, state = call.evaluation_ns, call.state

        changes = self.db.total_changes
        _, updated = self.log._ingest_with_state(call_id, delivery["event"], delivery.get("final_seq"), state)
        elapsed += perf_counter_ns() - started
        if cold_row is not None:
            if self.db.total_changes == changes:  # An idempotent retry stays cold.
                self._save(call_id, elapsed, checkpoint)
                return
            self.rehydrations += 1
            self.spill_rehydrations += checkpoint is not None

        if any(f["rule"] == "trace_integrity" for f in updated.previous["evidence"]):
            if call is None and len(self.active) == self.max_active:
                self._spill_oldest()
                self.evictions += 1
            self.active[call_id] = ActiveCall(updated, elapsed, self.high_water)
            self.active.move_to_end(call_id)
            self.peak_active = max(self.peak_active, len(self.active))
        else:
            self._save(call_id, elapsed, None)
            self.active.pop(call_id, None)

    def finish(self):
        while self.active:
            self._spill_oldest()


def measure_stream(log, stream, **limits):
    replay = WatermarkReplay(log, **limits)
    events = 0
    started = perf_counter_ns()
    for line in stream:
        replay.ingest(json.loads(line))
        events += 1
    replay.finish()
    seconds = (perf_counter_ns() - started) / 1e9

    calls, = log.connection.execute("SELECT COUNT(*) FROM bench_calls").fetchone()
    ranks = {p: (p * calls + 99) // 100 for p in (50, 95, 99)}
    latency = {}
    for index, (elapsed,) in enumerate(log.connection.execute(
        "SELECT evaluation_ns FROM bench_calls ORDER BY evaluation_ns"
    ), 1):
        for p, rank in ranks.items():
            if index == rank:
                latency[p] = elapsed / 1e6
    verdicts = dict.fromkeys((PASS, VIOLATION, UNKNOWN), 0)
    alerts = 0
    previous_id = None
    for call_id, payload in log.connection.execute(
        "SELECT call_id, record FROM decision_records ORDER BY call_id DESC, version DESC"
    ):
        record = json.loads(payload)
        if call_id != previous_id:
            verdicts[record["verdict"]] += 1
            previous_id = call_id
        alerts += record["remediation_action"] == REVERSAL_ALERT
    return {
        "calls": calls, "events": events, "wall_seconds": seconds, "calls_per_second": calls / seconds,
        "events_per_second": events / seconds, "call_latency_ms": latency, "peak_rss_mb": peak_rss_bytes() / 1e6,
        "peak_active": replay.peak_active, "max_active": replay.max_active, "watermark_evictions": replay.evictions,
        "late_rehydrations": replay.rehydrations, "spill_rehydrations": replay.spill_rehydrations,
        "final_verdicts": verdicts, "reversal_alerts": alerts,
    }


def run(calls, seed):
    with TemporaryDirectory(prefix="watermark-bench-") as folder:
        directory = Path(folder)
        path = directory / "deliveries.jsonl"
        write_jsonl(path, generate_stream(calls, seed))
        with path.open(encoding="utf-8") as stream, closing(ReplayLog(directory / "ledger.sqlite")) as log:
            report = measure_stream(log, stream)
    latency = report["call_latency_ms"]
    rows = [
        ("Total calls", f"{report['calls']:,}"), ("Total events processed", f"{report['events']:,}"),
        ("Replay wall time (s)", f"{report['wall_seconds']:.3f}"),
        ("Throughput (calls/s)", f"{report['calls_per_second']:,.1f}"),
        ("Throughput (events/s)", f"{report['events_per_second']:,.1f}"),
        ("Per-call evaluation p50 / p95 / p99 (ms)", " / ".join(f"{latency[p]:.3f}" for p in (50, 95, 99))),
        ("Peak RSS (MB)", f"{report['peak_rss_mb']:.2f}"),
        ("Peak active calls / limit", f"{report['peak_active']} / {report['max_active']}"),
        ("Watermark evictions", f"{report['watermark_evictions']:,}"),
        ("SQLite late rehydrations", f"{report['late_rehydrations']:,}"),
        ("  From watermark spills", f"{report['spill_rehydrations']:,}"),
        *((verdict, f"{count:,}") for verdict, count in report["final_verdicts"].items()),
        ("Reversal alerts", f"{report['reversal_alerts']:,}"),
    ]
    print(f"Streaming benchmark (SQLite WAL, seed {seed})")
    for label, value in rows:
        print(f"{label:<42} {value:>22}")
