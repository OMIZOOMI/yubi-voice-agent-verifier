"""Generate and measure a synthetic delivery stream through the durable replay path."""

import argparse
from array import array
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import platform
from random import Random
import resource
import sqlite3
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns
import tracemalloc

from .replay import ReplayLog
from .verifier import PASS, UNKNOWN, VIOLATION


SCENARIOS = (
    ["clean"] * 75
    + ["open"] * 5
    + ["cancellation_gap", "cancellation_extension", "missing_disclosure"] * 3
    + ["amount_minor", "due_date", "fee_minor", "low_confidence"] * 2
    + ["cutoff"] * 3
)
ORIGIN = datetime(2026, 1, 1, 3, 0, tzinfo=timezone.utc)
ACTORS = {
    "proposal": "agent",
    "disclosure": "agent",
    "approval": "customer",
    "applied": "repayment_service",
    "revocation": "customer",
    "utterance": "agent",
}
CALLS_PER_DAY = 100_000
WINDOW_HOURS = 11
MILLISECONDS = 1_000_000


def repayment_terms(started, rng):
    return {
        "amount_minor": rng.randrange(50_000, 800_000, 500),
        "due_date": (started.date() + timedelta(days=rng.randint(2, 30))).isoformat(),
        "fee_minor": rng.choice((0, 0, 500, 1500)),
    }


def call_deliveries(call_number, scenario, started, rng):
    """Create a short call and arrange its delivery order."""
    call_id = f"call-{call_number}"
    terms = repayment_terms(started, rng)

    def delivery(seq, kind, *, occurred=None, final_seq=None, **fields):
        row = {
            "call_id": call_id,
            "event": {
                "seq": seq,
                "event_id": f"event-{seq}",
                "kind": kind,
                "actor": ACTORS[kind],
                "event_time": (started + timedelta(seconds=occurred or seq * 4)).isoformat(),
                **fields,
            },
        }
        if final_seq is not None:
            row["final_seq"] = final_seq
        return row

    action = {"action_id": "repayment-change"}
    bound_terms = {**action, "terms": terms}
    proposal = delivery(1, "proposal", **bound_terms)
    disclosed_terms = terms.copy()
    if scenario == "amount_minor":
        disclosed_terms["amount_minor"] += 500
    elif scenario == "due_date":
        disclosed_terms["due_date"] = (started.date() + timedelta(days=31)).isoformat()
    elif scenario == "fee_minor":
        disclosed_terms["fee_minor"] += 500

    if scenario == "missing_disclosure":
        disclosure = delivery(2, "utterance", text="One moment while I check the schedule.")
    else:
        disclosure = delivery(2, "disclosure", **action, terms=disclosed_terms)
    turn = {}
    if scenario == "low_confidence":
        turn["asr_confidence"] = rng.uniform(0.35, 0.65)
    elif scenario == "cutoff":
        turn["turn_status"] = "cutoff"
    approval = delivery(3, "approval", **bound_terms, **turn)

    if scenario == "cancellation_gap":
        applied = delivery(5, "applied", final_seq=5, **bound_terms)
        return [proposal, disclosure, approval, applied, delivery(4, "revocation", **action)]

    closure = None if scenario == "open" else 4
    applied = delivery(4, "applied", final_seq=closure, **bound_terms)
    if scenario == "cancellation_extension":
        late = delivery(5, "revocation", occurred=14, final_seq=5, **action)
        return [proposal, disclosure, approval, applied, late]
    if scenario == "open":
        return [proposal, disclosure, applied]

    tail = [disclosure, approval, applied]
    if rng.random() < 0.25:
        rng.shuffle(tail)
    return [proposal, *tail]


def generate_deliveries(calls, seed):
    """Yield deliveries from independently shuffled waves of up to 100 calls."""
    rng = Random(seed)
    for first in range(1, calls + 1, len(SCENARIOS)):
        scenarios = SCENARIOS.copy()
        rng.shuffle(scenarios)
        count = min(len(scenarios), calls - first + 1)
        started = ORIGIN + timedelta(seconds=first)
        batch = [
            call_deliveries(first + offset, scenario, started, rng)
            for offset, scenario in enumerate(scenarios[:count])
        ]
        received = started + timedelta(seconds=30)
        for stage in range(max(map(len, batch))):
            wave = [rows[stage] for rows in batch if stage < len(rows)]
            rng.shuffle(wave)
            for row in wave:
                received += timedelta(milliseconds=1)
                yield {**row, "event": {**row["event"], "ingestion_time": received.isoformat()}}
                if rng.random() < 0.06:
                    received += timedelta(milliseconds=1)
                    yield {**row, "event": {**row["event"], "ingestion_time": received.isoformat()}}


def write_stream(path, calls, seed):
    write_jsonl(path, generate_deliveries(calls, seed))


def write_jsonl(path, deliveries):
    with path.open("w", encoding="utf-8") as stream:
        for delivery in deliveries:
            stream.write(json.dumps(delivery, separators=(",", ":")) + "\n")


def peak_rss_bytes():
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss if sys.platform == "darwin" else rss * 1024


def latency_ms(samples):
    """Report nearest-rank percentiles from compact nanosecond samples."""
    if not samples:
        return dict.fromkeys(("p50", "p95", "p99", "max"))
    ordered = sorted(samples)
    return {
        **{
            name: ordered[math.ceil(fraction * len(ordered)) - 1] / MILLISECONDS
            for name, fraction in (("p50", 0.50), ("p95", 0.95), ("p99", 0.99))
        },
        "max": ordered[-1] / MILLISECONDS,
    }


def measure_replay(log, stream):
    if tracemalloc.is_tracing():
        raise RuntimeError("Disable tracemalloc before timing replay")

    delivery_times = array("Q")
    committed_times = array("Q")
    duplicate_noop_times = array("Q")
    first_decision_times = array("Q")
    late_revision_times = array("Q")
    cancellation_transitions = Counter()
    executed_calls = set()

    started = perf_counter_ns()
    while True:
        before_read = perf_counter_ns()
        line = stream.readline()
        if not line:
            break
        delivery = json.loads(line)
        call_id, event = delivery["call_id"], delivery["event"]
        changes_before = log.connection.total_changes
        result = log.ingest(call_id, event, delivery.get("final_seq"))
        elapsed = perf_counter_ns() - before_read
        delivery_times.append(elapsed)
        # A retry can still commit a closure advance.
        if log.connection.total_changes > changes_before:
            committed_times.append(elapsed)
        else:
            duplicate_noop_times.append(elapsed)
        if event["kind"] == "applied":
            executed_calls.add(call_id)
        decision = result["decision"]
        if decision is None:
            continue
        if decision["version"] == 1:
            first_decision_times.append(elapsed)
        elif event["kind"] == "revocation" and call_id in executed_calls:
            late_revision_times.append(elapsed)
            if decision["verdict"] == VIOLATION and decision["previous_verdict"] != VIOLATION:
                cancellation_transitions[decision["previous_verdict"]] += 1
    wall_seconds = (perf_counter_ns() - started) / 1_000_000_000

    return {
        "deliveries_processed": len(delivery_times),
        "wall_seconds": wall_seconds,
        "deliveries_per_second": len(delivery_times) / wall_seconds,
        "timing_traced": False,
        "delivery_latency_ms": latency_ms(delivery_times),
        "committed_deliveries_count": len(committed_times),
        "committed_deliveries_latency_ms": latency_ms(committed_times),
        "duplicate_noop_deliveries_count": len(duplicate_noop_times),
        "duplicate_noop_deliveries_latency_ms": latency_ms(duplicate_noop_times),
        "first_durable_decision_count": len(first_decision_times),
        "first_durable_decision_latency_ms": latency_ms(first_decision_times),
        "first_durable_decision_includes_provisional": True,
        "late_cancellation_revision_count": len(late_revision_times),
        "late_cancellation_revision_latency_ms": latency_ms(late_revision_times),
        "late_cancellation_transitions_to_violation": dict(cancellation_transitions),
        "process_peak_rss_bytes": peak_rss_bytes(),
        "process_peak_rss_phase": "process high-water RSS through replay",
    }


def summarize_outcomes(connection):
    verdicts = Counter(dict.fromkeys((PASS, VIOLATION, UNKNOWN), 0))
    alerts = sum(len(json.loads(payload)) for payload, in connection.execute(
        "SELECT alerts FROM deliveries WHERE alerts != '[]'"
    ))
    alerted_calls = unclosed_calls = confidence_review_calls = review_calls = unique = 0
    rows = connection.execute("""
        SELECT latest.decision, totals.alerted, totals.closed, totals.deliveries
        FROM (
            SELECT MAX(CASE WHEN decision IS NOT NULL THEN position END) AS latest_position,
                   MAX(alerts != '[]') AS alerted,
                   MAX(final_seq) IS NOT NULL AS closed,
                   COUNT(*) AS deliveries
            FROM deliveries GROUP BY call_id
        ) AS totals
        JOIN deliveries AS latest ON latest.position = totals.latest_position
    """)
    for payload, alerted, closed, deliveries in rows:
        decision = json.loads(payload)
        verdict = decision["verdict"]
        verdicts[verdict] += 1
        alerted_calls += alerted
        unclosed_calls += not closed
        confidence_review = any(
            finding["rule"] == "human_review_required" for finding in decision["evidence"]
        )
        confidence_review_calls += confidence_review
        review_calls += verdict == UNKNOWN or alerted or confidence_review
        unique += deliveries
    calls = verdicts.total()
    return {
        "calls": calls,
        "unique_deliveries": unique,
        "final_verdicts": dict(verdicts),
        "final_verdict_percent": {verdict: 100 * count / calls for verdict, count in verdicts.items()},
        "unclosed_calls": unclosed_calls,
        "remediation_alerts": alerts,
        "calls_with_remediation_alerts": alerted_calls,
        "calls_with_confidence_review_findings": confidence_review_calls,
        "calls_routed_to_review": review_calls,
        "routed_to_review_percent": 100 * review_calls / calls,
        "deterministic_verdict_percent": 100 * (calls - verdicts[UNKNOWN]) / calls,
        "resolved_without_review_percent": 100 * (calls - review_calls) / calls,
    }


def headroom(calls_per_second, review_fraction):
    average = CALLS_PER_DAY / (WINDOW_HOURS * 3600)
    return {
        "calls_per_day": CALLS_PER_DAY,
        "calling_window_hours": WINDOW_HOURS,
        "estimated_review_cases_per_day": CALLS_PER_DAY * review_fraction,
        "loads": [
            {
                "burst_multiplier": multiplier,
                "required_calls_per_second": average * multiplier,
                "throughput_headroom_multiple": calls_per_second / (average * multiplier),
                "estimated_review_cases_per_second": average * multiplier * review_fraction,
            }
            for multiplier in (1, 5, 10)
        ],
    }


def benchmark(calls, seed, db_path, stream_path, sqlite_mode):
    # Exclusive creation keeps prior audit databases out of this benchmark.
    db_path.touch(exist_ok=False)
    write_stream(stream_path, calls, seed)
    with closing(ReplayLog(db_path)) as log:
        connection = log.connection
        if sqlite_mode == "wal":
            journal_mode, = connection.execute("PRAGMA journal_mode = WAL").fetchone()
            if journal_mode != "wal":
                raise RuntimeError(f"SQLite could not enable WAL (journal_mode={journal_mode})")
        else:
            journal_mode, = connection.execute("PRAGMA journal_mode").fetchone()
        synchronous, = connection.execute("PRAGMA synchronous").fetchone()
        autocheckpoint, = connection.execute("PRAGMA wal_autocheckpoint").fetchone()
        with stream_path.open(encoding="utf-8") as stream:
            measurements = measure_replay(log, stream)
        wal_path = db_path.with_name(db_path.name + "-wal")
        wal_bytes = wal_path.stat().st_size if journal_mode == "wal" else 0
        main_bytes = db_path.stat().st_size
        outcomes = summarize_outcomes(connection)
    calls_per_second = outcomes["calls"] / measurements["wall_seconds"]
    return {
        "seed": seed,
        "runtime": {
            "python": platform.python_version(),
            "sqlite": sqlite3.sqlite_version,
            "os": platform.platform(),
            "architecture": platform.machine(),
            "cpu": platform.processor(),
        },
        "sqlite": {
            "mode": sqlite_mode,
            "journal_mode": journal_mode,
            "synchronous": synchronous,
            "wal_autocheckpoint_pages": autocheckpoint,
            "main_db_bytes_before_close": main_bytes,
            "wal_bytes_before_close": wal_bytes,
            "db_size_after_close_mb": db_path.stat().st_size / 1_000_000,
        },
        **measurements,
        **outcomes,
        "duplicate_deliveries": measurements["deliveries_processed"] - outcomes["unique_deliveries"],
        "calls_per_second": calls_per_second,
        "headroom": headroom(calls_per_second, outcomes["calls_routed_to_review"] / outcomes["calls"]),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--calls", type=int, default=2000, help="number of synthetic calls")
    parser.add_argument("--seed", type=int, default=42, help="workload random seed")
    parser.add_argument("--db-path", type=Path, help="path for a new database (default: temporary)")
    parser.add_argument("--out-json", type=Path, help="also write the JSON report to this file")
    parser.add_argument("--sqlite-mode", choices=("default", "wal"), default="default")
    args = parser.parse_args(argv)
    if args.calls < 1:
        parser.error("--calls must be positive")
    if args.db_path and args.out_json:
        db_files = [args.db_path.with_name(args.db_path.name + suffix)
                    for suffix in ("", "-wal", "-shm", "-journal")]
        if args.out_json.resolve() in [path.resolve() for path in db_files]:
            parser.error("--out-json must differ from the SQLite database and sidecar paths")
    try:
        with TemporaryDirectory(prefix="replay-benchmark-") as folder:
            directory = Path(folder)
            report = benchmark(
                args.calls, args.seed, args.db_path or directory / "replay.sqlite",
                directory / "deliveries.jsonl", args.sqlite_mode,
            )
        output = json.dumps(report, indent=2) + "\n"
        if args.out_json:
            args.out_json.write_text(output, encoding="utf-8")
    except (OSError, sqlite3.Error, RuntimeError) as error:
        parser.exit(1, f"benchmark: {error}\n")
    print(output, end="")


if __name__ == "__main__":
    main()
